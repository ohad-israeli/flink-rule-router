package com.filterroute.compiler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.filterroute.compiler.model.RuleExpression;
import com.filterroute.compiler.model.RuleUpdate;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Stand-in for the customer-facing rule-authoring UI/API (out of scope - see
 * the root README): compiles a WHERE-clause string into a RuleUpdate
 * and either prints it (--dry-run) or publishes it to filter-control.
 *
 * Usage:
 *   --where "action IN ('Drop','Reject') AND isnotempty(orig)" \
 *   --customer-id cust-1 --rule-id rule-1 [--action UPSERT|DELETE] \
 *   [--bootstrap-servers localhost:9092] [--topic filter-control] [--dry-run]
 *   [--security-protocol SASL_SSL --sasl-username <key> --sasl-password <secret>]
 *
 * SASL flags target the real Confluent Cloud filter-control topic (see
 * ../terraform-confluent-cloud) the same way FilterRouteJob does - plain
 * Kafka when omitted, matching every pre-existing local/self-managed use.
 * --sasl-username/--sasl-password also read from CC_API_KEY/CC_API_SECRET
 * env vars, so the raw key/secret never needs to appear in shell history.
 */
public class PredicateCompilerCli {

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);

        String customerId = require(params, "customer-id");
        String ruleId = require(params, "rule-id");
        RuleUpdate.Action action = RuleUpdate.Action.valueOf(params.getOrDefault("action", "UPSERT"));

        RuleExpression expression = null;
        if (action == RuleUpdate.Action.UPSERT) {
            String where = require(params, "where");
            expression = WhereClauseCompiler.compile(where);
        }

        RuleUpdate update = new RuleUpdate(action, customerId, ruleId, expression);

        ObjectMapper mapper = new ObjectMapper();
        byte[] json = mapper.writeValueAsBytes(update);

        if (params.containsKey("dry-run")) {
            System.out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(update));
            return;
        }

        String bootstrapServers = params.getOrDefault("bootstrap-servers", "localhost:9092");
        String topic = params.getOrDefault("topic", "filter-control");

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArraySerializer.class.getName());
        applySaslIfConfigured(producerProps, params);

        try (Producer<String, byte[]> producer = new KafkaProducer<>(producerProps)) {
            producer.send(new ProducerRecord<>(topic, customerId + ":" + ruleId, json)).get();
        }

        System.out.println("Published " + action + " for customer=" + customerId + " rule=" + ruleId + " to '" + topic + "'");
        System.out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(update));
    }

    // Absent --security-protocol, producerProps is untouched - PLAINTEXT default,
    // matching every pre-existing local/self-managed use of this CLI.
    private static void applySaslIfConfigured(Properties producerProps, Map<String, String> params) {
        String securityProtocol = params.get("security-protocol");
        if (securityProtocol == null) {
            return;
        }
        String username = params.getOrDefault("sasl-username", System.getenv("CC_API_KEY"));
        String password = params.getOrDefault("sasl-password", System.getenv("CC_API_SECRET"));
        if (username == null || password == null) {
            throw new IllegalArgumentException(
                    "--security-protocol was set but --sasl-username/--sasl-password are missing "
                            + "(via those flags or CC_API_KEY/CC_API_SECRET env vars)");
        }

        producerProps.put("security.protocol", securityProtocol);
        producerProps.put("sasl.mechanism", "PLAIN");
        producerProps.put("sasl.jaas.config", String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                username, password));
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
