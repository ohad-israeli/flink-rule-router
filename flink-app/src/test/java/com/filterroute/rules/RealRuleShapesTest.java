package com.filterroute.rules;

import com.filterroute.model.RawEvent;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Builds expression trees for the two real KQL examples from the ADX system
 * being replaced (filtering portion only - the ingestionTime window, take
 * limit, and summarize/aggregation stages are out of scope for now, see
 * root README open questions). If these pass, the expression model can
 * actually represent the rules people write today, not just hypothetical ones.
 */
class RealRuleShapesTest {

    // query 1: product == "IPS" and tostring(record.attack_info) in (...) and isnotempty(dst)
    private static RuleExpression ipsAttackRule() {
        return new AndExpression(List.of(
                new LeafCondition("product", ConditionOp.EQ, "IPS"),
                new LeafCondition("record.attack_info", ConditionOp.IN, List.of(
                        "Apache Log4j Remote Code Execution (CVE-2021-44228)",
                        "Check Point VPN Information Disclosure (CVE-2024-24919)",
                        "SQL Injection Scanning Attempt"
                )),
                new LeafCondition("dst", ConditionOp.IS_NOT_EMPTY, null)
        ));
    }

    @Test
    void ipsRule_matchesKnownAttackWithNestedFieldAndNonEmptyDst() {
        RawEvent event = eventWith(Map.of(
                "product", "IPS",
                "dst", "10.0.0.5",
                "record", Map.of("attack_info", "SQL Injection Scanning Attempt")
        ));
        assertTrue(ipsAttackRule().test(event));
    }

    @Test
    void ipsRule_missesWhenAttackNotInList() {
        RawEvent event = eventWith(Map.of(
                "product", "IPS",
                "dst", "10.0.0.5",
                "record", Map.of("attack_info", "Something Unlisted")
        ));
        assertFalse(ipsAttackRule().test(event));
    }

    @Test
    void ipsRule_missesWhenDstIsEmpty() {
        RawEvent event = eventWith(Map.of(
                "product", "IPS",
                "dst", "",
                "record", Map.of("attack_info", "SQL Injection Scanning Attempt")
        ));
        assertFalse(ipsAttackRule().test(event));
    }

    @Test
    void ipsRule_missesWhenNestedFieldMissingEntirely() {
        RawEvent event = eventWith(Map.of(
                "product", "IPS",
                "dst", "10.0.0.5"
        ));
        assertFalse(ipsAttackRule().test(event));
    }

    // query 2: action in ("Drop","Reject") and isnotempty(orig) and
    //   (environment_id in (mgmtIds) or orig_log_server in (serverIds)
    //    or orig_log_server_ip in (serverIps)
    //    or (isempty(environment_id) and isempty(orig_log_server) and isempty(orig_log_server_ip)))
    private static RuleExpression dropRejectScopedRule() {
        return new AndExpression(List.of(
                new LeafCondition("action", ConditionOp.IN, List.of("Drop", "Reject")),
                new LeafCondition("orig", ConditionOp.IS_NOT_EMPTY, null),
                new OrExpression(List.of(
                        new LeafCondition("environment_id", ConditionOp.IN, List.of("env-1", "env-2")),
                        new LeafCondition("orig_log_server", ConditionOp.IN, List.of("srv-1")),
                        new LeafCondition("orig_log_server_ip", ConditionOp.IN, List.of("10.1.1.1")),
                        new AndExpression(List.of(
                                new LeafCondition("environment_id", ConditionOp.IS_EMPTY, null),
                                new LeafCondition("orig_log_server", ConditionOp.IS_EMPTY, null),
                                new LeafCondition("orig_log_server_ip", ConditionOp.IS_EMPTY, null)
                        ))
                ))
        ));
    }

    @Test
    void dropRejectRule_matchesWhenScopedToConfiguredEnvironment() {
        RawEvent event = eventWith(Map.of(
                "action", "Drop",
                "orig", "fw-1",
                "environment_id", "env-2"
        ));
        assertTrue(dropRejectScopedRule().test(event));
    }

    @Test
    void dropRejectRule_matchesWhenFullyUnscoped() {
        // the fallback branch: no scope fields set at all -> match everything
        RawEvent event = eventWith(withNulls("action", "Reject", "orig", "fw-2"));
        assertTrue(dropRejectScopedRule().test(event));
    }

    @Test
    void dropRejectRule_missesWhenScopedToADifferentEnvironment() {
        RawEvent event = eventWith(Map.of(
                "action", "Drop",
                "orig", "fw-1",
                "environment_id", "some-other-env"
        ));
        assertFalse(dropRejectScopedRule().test(event));
    }

    @Test
    void dropRejectRule_missesWhenActionNotDropOrReject() {
        RawEvent event = eventWith(Map.of(
                "action", "Accept",
                "orig", "fw-1",
                "environment_id", "env-2"
        ));
        assertFalse(dropRejectScopedRule().test(event));
    }

    private static Map<String, Object> withNulls(Object... kv) {
        Map<String, Object> fields = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            fields.put((String) kv[i], kv[i + 1]);
        }
        // environment_id / orig_log_server / orig_log_server_ip intentionally absent -> resolve() returns null -> isEmpty
        return fields;
    }

    private static RawEvent eventWith(Map<String, Object> fields) {
        return new RawEvent("cust-1", "log-1", fields);
    }
}
