package com.filterroute.compiler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.filterroute.compiler.model.RuleUpdate;
import com.filterroute.serde.RuleUpdateDeserializationSchema;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The real check: this module and flink-app were built independently, each
 * with its own copy of the RuleExpression tree classes (see the model
 * package's Javadoc - JSON shape is the contract, not shared Java code). This
 * proves they actually agree on that shape, by compiling a WHERE-clause here,
 * serializing it with THIS module's Jackson setup, then deserializing and
 * evaluating it with flink-app's ACTUAL RuleUpdateDeserializationSchema and
 * RuleExpression.test() - not a duplicate evaluator, the real thing.
 *
 * Requires `mvn install` in ../flink-app first (see pom.xml).
 */
class CrossValidationWithFlinkAppTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void simpleRuleRoundTripsAndEvaluatesCorrectly() throws Exception {
        var compiled = new RuleUpdate(RuleUpdate.Action.UPSERT, "cust-1", "rule-1",
                WhereClauseCompiler.compile("region = 'us-east'"));

        com.filterroute.model.RuleUpdate flinkAppUpdate = deserializeWithFlinkApp(compiled);

        assertTrue(flinkAppUpdate.getExpression().test(eventWith(Map.of("region", "us-east"))));
        assertFalse(flinkAppUpdate.getExpression().test(eventWith(Map.of("region", "us-west"))));
    }

    @Test
    void query1ShapeRoundTripsAndEvaluatesCorrectly() throws Exception {
        var compiled = new RuleUpdate(RuleUpdate.Action.UPSERT, "cust-1", "rule-1", WhereClauseCompiler.compile(
                "product = 'IPS' AND record.attack_info IN ('SQL Injection Scanning Attempt') AND isnotempty(dst)"));

        com.filterroute.model.RuleUpdate flinkAppUpdate = deserializeWithFlinkApp(compiled);

        assertTrue(flinkAppUpdate.getExpression().test(eventWith(Map.of(
                "product", "IPS", "dst", "10.0.0.5",
                "record", Map.of("attack_info", "SQL Injection Scanning Attempt")))));
        assertFalse(flinkAppUpdate.getExpression().test(eventWith(Map.of(
                "product", "IPS", "dst", "", // empty -> isnotempty fails
                "record", Map.of("attack_info", "SQL Injection Scanning Attempt")))));
    }

    @Test
    void query2ShapeWithNestedOrRoundTripsAndEvaluatesCorrectly() throws Exception {
        var compiled = new RuleUpdate(RuleUpdate.Action.UPSERT, "cust-1", "rule-1", WhereClauseCompiler.compile(
                "action IN ('Drop', 'Reject') AND isnotempty(orig) AND "
                        + "(environment_id IN ('env-2') OR "
                        + "(environment_id IS EMPTY AND orig_log_server IS EMPTY AND orig_log_server_ip IS EMPTY))"));

        com.filterroute.model.RuleUpdate flinkAppUpdate = deserializeWithFlinkApp(compiled);

        // scoped match
        assertTrue(flinkAppUpdate.getExpression().test(eventWith(new HashMap<>(Map.of(
                "action", "Drop", "orig", "fw-1", "environment_id", "env-2")))));

        // fully unscoped fallback match (fields absent entirely -> isempty)
        Map<String, Object> unscoped = new HashMap<>();
        unscoped.put("action", "Reject");
        unscoped.put("orig", "fw-2");
        assertTrue(flinkAppUpdate.getExpression().test(eventWith(unscoped)));

        // scoped to a DIFFERENT environment -> no match
        assertFalse(flinkAppUpdate.getExpression().test(eventWith(new HashMap<>(Map.of(
                "action", "Drop", "orig", "fw-1", "environment_id", "some-other-env"))))
        );
    }

    private com.filterroute.model.RuleUpdate deserializeWithFlinkApp(RuleUpdate compiledHere) throws Exception {
        byte[] json = objectMapper.writeValueAsBytes(compiledHere);
        return new RuleUpdateDeserializationSchema().deserialize(json);
    }

    private static com.filterroute.model.RawEvent eventWith(Map<String, Object> fields) {
        return new com.filterroute.model.RawEvent("cust-1", "log-1", fields);
    }
}
