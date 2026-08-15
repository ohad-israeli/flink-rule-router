package com.filterroute.listing;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.ListBlobsOptions;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Real listing connector, modeled on the standard "list, don't fetch" Kafka Connect source-connector pattern
 * (see flink-app/README.md): lists Azure Blob Storage and publishes ONLY each
 * blob's URI - as both Kafka key and value, matching that precedent exactly -
 * to the blob-notifications topic. No blob content is ever read here.
 *
 * Standalone app for now, not a packaged Kafka Connect SourceConnector - the
 * immediate goal is proving listing+publish throughput against the ~34,700-
 * 69,400 files/min target (50-100M records/day), not deployment packaging.
 *
 * TWO LISTING STRATEGIES:
 *
 * 1. Full-scan (default, --since-checkpoint unset or --time-partitioned not
 *    passed): walks the whole container every run, filtering by lastModified
 *    client-side - Azure's list API has no server-side "modified since"
 *    filter. Fine at the scale tested here (100K+ blobs); does NOT scale if
 *    old blobs can never be deleted, since every cycle re-walks the entire,
 *    ever-growing history just to filter almost all of it back out again.
 *
 * 2. Time-partitioned (--time-partitioned): only lists a small, BOUNDED
 *    window of recent time-prefixes (current period + --active-window-size
 *    previous, each --active-window-unit long), computed directly from
 *    wall-clock time - never discovers or walks older prefixes at all, so
 *    listing cost stays roughly constant regardless of how much undeletable
 *    history has piled up. --time-partition-pattern and --active-window-unit
 *    must agree on granularity (e.g. pattern "yyyy/MM/dd/HH/mm/" needs
 *    unit=minutes - stepping by hours would format-collide onto one minute
 *    value per hour and silently skip the other 59). Requires the upload
 *    side to actually lay blobs out this way - an assumption about
 *    production's real layout that should be confirmed, not guessed (see
 *    root README's open questions). Falls back to strategy 1's behavior if
 *    that assumption is wrong - it would just find nothing outside the
 *    active window and never surface blobs sitting under a different layout.
 *
 * CHECKPOINTING: the watermark (last-seen lastModified) is stored as a small
 * blob (BlobCheckpointStore), not a local file - a local file does not
 * survive the connector restarting on a different machine/pod, which in any
 * real k8s deployment is the common case, not an edge case.
 *
 * Each resolved hour-prefix is listed with Azure's FLAT listing (listBlobs,
 * not listBlobsByHierarchy) - Blob Storage has no real directories, just
 * "/"-delimited names, and a flat prefix match includes every blob whose
 * name starts with that prefix regardless of how many further "/" segments
 * follow. So a real production layout with per-customer or per-shard
 * subdirectories nested under the hour (e.g.
 * "incoming/2026/08/15/14/cust-42/file.json.gz") is picked up automatically
 * by construction - not a separate feature, a consequence of using flat
 * listing here rather than hierarchy listing.
 */
public class BlobListingPublisher {

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);

        String connectionString = require(params, "connection-string");
        String container = params.getOrDefault("container", "source-events");
        String prefix = params.getOrDefault("prefix", "incoming/");
        String bootstrapServers = params.getOrDefault("bootstrap-servers", "localhost:9092");
        String topic = params.getOrDefault("topic", "blob-notifications");
        boolean dryRun = params.containsKey("dry-run");
        int reportEveryN = Integer.parseInt(params.getOrDefault("report-every", "5000"));
        boolean timePartitioned = params.containsKey("time-partitioned");
        int activeWindowSize = Integer.parseInt(params.getOrDefault("active-window-size", "10"));
        String timePartitionPattern = params.getOrDefault("time-partition-pattern", "yyyy/MM/dd/HH/mm/");
        String activeWindowUnitName = params.getOrDefault("active-window-unit", "minutes");
        ChronoUnit activeWindowUnit;
        try {
            activeWindowUnit = ChronoUnit.valueOf(activeWindowUnitName.toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Invalid --active-window-unit '" + activeWindowUnitName + "' - expected e.g. minutes or hours");
        }
        DateTimeFormatter timePartitionFormat;
        try {
            timePartitionFormat = DateTimeFormatter.ofPattern(timePartitionPattern);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Invalid --time-partition-pattern '" + timePartitionPattern + "': " + e.getMessage(), e);
        }

        BlobContainerClient containerClient = new BlobContainerClientBuilder()
                .connectionString(connectionString)
                .containerName(container)
                .buildClient();

        String checkpointContainerName = params.getOrDefault("checkpoint-container", container);
        String checkpointBlobName = params.getOrDefault("checkpoint-blob-name", "_checkpoints/listing-connector.checkpoint");
        BlobContainerClient checkpointContainerClient = checkpointContainerName.equals(container)
                ? containerClient
                : new BlobContainerClientBuilder()
                        .connectionString(connectionString)
                        .containerName(checkpointContainerName)
                        .buildClient();
        BlobCheckpointStore checkpointStore = new BlobCheckpointStore(checkpointContainerClient, checkpointBlobName);

        OffsetDateTime since = checkpointStore.read();
        if (since != null) {
            System.out.println("Incremental mode: only publishing blobs modified after " + since
                    + " (watermark at " + checkpointContainerName + "/" + checkpointBlobName + ")");
        }

        Producer<String, String> producer = dryRun ? null : new KafkaProducer<>(producerConfig(bootstrapServers));

        List<String> prefixesToScan;
        if (timePartitioned) {
            prefixesToScan = activeWindowPrefixes(prefix, activeWindowSize, activeWindowUnit, timePartitionFormat);
            System.out.println("Time-partitioned mode: scanning " + prefixesToScan.size()
                    + " prefix(es) (pattern '" + timePartitionPattern + "', step=" + activeWindowUnitName
                    + "), not the whole container: " + prefixesToScan);
        } else {
            prefixesToScan = List.of(prefix);
        }

        long published = 0;
        long skippedNotModified = 0;
        OffsetDateTime maxModified = since;
        Instant start = Instant.now();

        try {
            for (String scanPrefix : prefixesToScan) {
                ListBlobsOptions options = new ListBlobsOptions().setPrefix(scanPrefix);
                for (BlobItem blob : containerClient.listBlobs(options, null)) {
                    OffsetDateTime lastModified = blob.getProperties().getLastModified();
                    if (since != null && !lastModified.isAfter(since)) {
                        skippedNotModified++;
                        continue;
                    }
                    if (maxModified == null || lastModified.isAfter(maxModified)) {
                        maxModified = lastModified;
                    }

                    String uri = containerClient.getBlobContainerUrl() + "/" + blob.getName();
                    if (!dryRun) {
                        producer.send(new ProducerRecord<>(topic, uri, uri));
                    }
                    published++;

                    if (published % reportEveryN == 0) {
                        printProgress(published, start);
                    }
                }
            }
        } finally {
            if (producer != null) {
                producer.flush();
                producer.close();
            }
        }

        Duration elapsed = Duration.between(start, Instant.now());
        double filesPerMinute = elapsed.toMillis() == 0 ? 0 : published / (elapsed.toMillis() / 60_000.0);

        System.out.println();
        System.out.println("Done.");
        System.out.println("  Published:        " + published + (dryRun ? " (dry-run, no Kafka)" : " notification(s) to '" + topic + "'"));
        System.out.println("  Skipped (unmod.):  " + skippedNotModified);
        System.out.println("  Elapsed:           " + elapsed.toSeconds() + "s");
        System.out.println("  Rate:              " + String.format("%,.0f", filesPerMinute) + " files/min");
        System.out.println("  Target (req'd):    34,700-69,400 files/min (50-100M records/day)");
        System.out.println("  Result:            " + (filesPerMinute >= 34_700 ? "MEETS low end of target" : "BELOW target"));

        if (!dryRun && maxModified != null) {
            checkpointStore.write(maxModified);
        }
    }

    /**
     * Candidate prefixes computed directly from wall-clock time - current
     * period plus activeWindowSize previous ones, stepping by
     * activeWindowUnit and formatted through the configurable
     * --time-partition-pattern - never discovered by listing older history.
     * Deduplicated (preserving order): a pattern coarser than the step unit
     * (e.g. day-level pattern stepped by minutes) would otherwise format many
     * consecutive steps to the same string and list it redundantly every time.
     */
    static List<String> activeWindowPrefixes(String basePrefix, int activeWindowSize, ChronoUnit activeWindowUnit,
                                              DateTimeFormatter timePartitionFormat) {
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        List<String> prefixes = new ArrayList<>();
        for (int step = activeWindowSize; step >= 0; step--) {
            OffsetDateTime period = now.minus(step, activeWindowUnit);
            String candidate = basePrefix + period.format(timePartitionFormat);
            if (!prefixes.contains(candidate)) {
                prefixes.add(candidate);
            }
        }
        return prefixes;
    }

    private static void printProgress(long published, Instant start) {
        Duration elapsed = Duration.between(start, Instant.now());
        double rate = elapsed.toMillis() == 0 ? 0 : published / (elapsed.toMillis() / 60_000.0);
        System.out.printf("  ...%,d published, %,.0f files/min so far%n", published, rate);
    }

    private static Properties producerConfig(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // small messages (a URI each), optimize for throughput over latency
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        return props;
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> params = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (!arg.startsWith("--")) {
                continue;
            }
            String key = arg.substring(2);
            if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                params.put(key, args[++i]);
            } else {
                params.put(key, "true");
            }
        }
        return params;
    }

    private static String require(Map<String, String> params, String key) {
        String value = params.get(key);
        if (value == null) {
            throw new IllegalArgumentException("Missing required --" + key);
        }
        return value;
    }
}
