package com.filterroute;

import com.filterroute.model.Match;
import com.filterroute.model.RawEvent;
import com.filterroute.model.RuleUpdate;
import com.filterroute.process.BlobFetchFunction;
import com.filterroute.process.CustomerScopedRuleMatchFunction;
import com.filterroute.serde.MatchSerializationSchema;
import com.filterroute.serde.RuleUpdateDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaSinkBuilder;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

/**
 * Wires the pipeline described in the root README:
 *
 *   blob-notifications (URI only) -> fetch content from Azure -> extract
 *   customer_id -> keyBy(customer_id) -+
 *                                       \
 *   filter-control (rule upserts/deletes) -> broadcast --------+--> CustomerScopedRuleMatchFunction -> matches
 *
 * Every event is checked only against its own customer's rules, never the
 * full per-region rule set - see CustomerScopedRuleMatchFunction.
 */
public class FilterRouteJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        // blob-notifications stays on the self-managed cluster (see cmf-deploy); its
        // bootstrap servers are also the default for filter-control/matches so every
        // pre-existing local/e2e test (single in-cluster Kafka, no CC) keeps working
        // unchanged. Passing --cc.bootstrap-servers switches filter-control/matches
        // only to real Confluent Cloud over SASL_SSL.
        String bootstrapServers = params.get("kafka.bootstrap-servers", "localhost:9092");
        String ccBootstrapServers = params.get("cc.bootstrap-servers", bootstrapServers);
        String ccApiKey = params.get("cc.api-key", System.getenv("CC_API_KEY"));
        String ccApiSecret = params.get("cc.api-secret", System.getenv("CC_API_SECRET"));
        boolean useConfluentCloud = params.has("cc.bootstrap-servers");
        if (useConfluentCloud && (ccApiKey == null || ccApiSecret == null)) {
            throw new IllegalArgumentException(
                    "cc.bootstrap-servers was set but cc.api-key/cc.api-secret are missing "
                            + "(via --cc.api-key/--cc.api-secret or CC_API_KEY/CC_API_SECRET env vars)");
        }
        String notificationsTopic = params.get("topic.blob-notifications", "blob-notifications");
        String filterControlTopic = params.get("topic.filter-control", "filter-control");
        String matchesTopic = params.get("topic.matches", "matches");
        String consumerGroup = params.get("kafka.group-id", "filter-route-job");
        // Prefer the CLI arg (all local testing so far), but fall back to an env
        // var so a real k8s deployment can source it from a Secret instead of
        // putting it in plaintext in the FlinkApplication resource spec.
        String azureConnectionString = params.get("azure.connection-string", System.getenv("AZURE_CONNECTION_STRING"));
        if (azureConnectionString == null) {
            throw new IllegalArgumentException(
                    "Azure connection string required via --azure.connection-string or AZURE_CONNECTION_STRING env var");
        }
        String customerIdField = params.get("field.customer-id", "customer_id");
        String logIdField = params.get("field.log-id", "log_id");
        long checkpointIntervalMs = params.getLong("checkpoint.interval-ms", 30_000L);
        String checkpointStorage = params.get("checkpoint.storage", "file:///tmp/filter-route-checkpoints");
        long asyncFetchTimeoutMs = params.getLong("async.fetch-timeout-ms", 30_000L);
        // max in-flight fetches per subtask; Little's Law - at ~1,160 events/sec
        // (high end of the 34,700-69,400 files/min requirement) and, say, 50ms/fetch,
        // sustaining that needs roughly rate x latency =~ 58 concurrent requests, so
        // 200 leaves real headroom without letting one slow subtask queue unboundedly.
        int asyncFetchCapacity = params.getInt("async.fetch-capacity", 200);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        configureCheckpointing(env, checkpointIntervalMs, checkpointStorage);

        KafkaSource<String> notificationSource = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(notificationsTopic)
                .setGroupId(consumerGroup)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSourceBuilder<RuleUpdate> filterControlSourceBuilder = KafkaSource.<RuleUpdate>builder()
                .setBootstrapServers(ccBootstrapServers)
                .setTopics(filterControlTopic)
                .setGroupId(consumerGroup + "-filter-control")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new RuleUpdateDeserializationSchema());
        if (useConfluentCloud) {
            applyConfluentCloudSasl(filterControlSourceBuilder::setProperty, ccApiKey, ccApiSecret);
        }
        KafkaSource<RuleUpdate> filterControlSource = filterControlSourceBuilder.build();

        DataStream<String> notifications = env
                .fromSource(notificationSource, WatermarkStrategy.noWatermarks(), "blob-notifications")
                .name("blob-notifications-source");

        // unordered + async: many blob fetches in flight per subtask instead of one
        // at a time (see BlobFetchFunction/BlobContentFetcher for why a synchronous
        // fetch-per-record can't hit the throughput requirement). Unordered because
        // nothing downstream needs strict cross-event ordering (open question in the
        // root README), so a slow fetch shouldn't head-of-line-block faster ones.
        DataStream<RawEvent> events = AsyncDataStream.unorderedWait(
                        notifications,
                        new BlobFetchFunction(azureConnectionString, customerIdField, logIdField),
                        asyncFetchTimeoutMs, TimeUnit.MILLISECONDS,
                        asyncFetchCapacity)
                .name("fetch-blob-content-async");

        BroadcastStream<RuleUpdate> ruleUpdates = env
                .fromSource(filterControlSource, WatermarkStrategy.noWatermarks(), "filter-control")
                .broadcast(CustomerScopedRuleMatchFunction.RULES_STATE_DESCRIPTOR);

        DataStream<Match> matches = events
                .keyBy(RawEvent::getCustomerId)
                .connect(ruleUpdates)
                .process(new CustomerScopedRuleMatchFunction())
                .name("customer-scoped-rule-match");

        KafkaSinkBuilder<Match> sinkBuilder = KafkaSink.<Match>builder()
                .setBootstrapServers(ccBootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(matchesTopic)
                        .setValueSerializationSchema(new MatchSerializationSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE);
        if (useConfluentCloud) {
            applyConfluentCloudSasl(sinkBuilder::setProperty, ccApiKey, ccApiSecret);
        }
        KafkaSink<Match> sink = sinkBuilder.build();

        matches.sinkTo(sink).name("matches-sink");

        env.execute("filter-route-job");
    }

    // JAAS config embeds the raw API key/secret; the value only ever flows through
    // KafkaSourceBuilder/KafkaSinkBuilder into the connector's client properties,
    // never logged - same handling standard as AZURE_CONNECTION_STRING above.
    private static void applyConfluentCloudSasl(BiConsumer<String, String> setProperty, String apiKey, String apiSecret) {
        setProperty.accept("security.protocol", "SASL_SSL");
        setProperty.accept("sasl.mechanism", "PLAIN");
        setProperty.accept("sasl.jaas.config", String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                apiKey, apiSecret));
    }

    private static void configureCheckpointing(StreamExecutionEnvironment env, long intervalMs, String storagePath) {
        env.enableCheckpointing(intervalMs, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().enableUnalignedCheckpoints(true);
        env.getCheckpointConfig().setCheckpointStorage(storagePath);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);
        env.setStateBackend(new EmbeddedRocksDBStateBackend(true)); // true = incremental checkpoints
    }
}
