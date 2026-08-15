package com.filterroute.process;

import com.filterroute.model.Match;
import com.filterroute.model.RawEvent;
import com.filterroute.model.RuleUpdate;
import com.filterroute.rules.AndExpression;
import com.filterroute.rules.ConditionOp;
import com.filterroute.rules.LeafCondition;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises CustomerScopedRuleMatchFunction through Flink's actual broadcast
 * operator (not just plain Java calls to CompiledRule.matches()) - this is
 * what proves the broadcast state wiring itself works, not just the predicate
 * logic in isolation (see RealRuleShapesTest for that).
 */
class CustomerScopedRuleMatchFunctionTest {

    private KeyedBroadcastOperatorTestHarness<String, RawEvent, RuleUpdate, Match> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                new CustomerScopedRuleMatchFunction(),
                RawEvent::getCustomerId,
                TypeInformation.of(String.class),
                CustomerScopedRuleMatchFunction.RULES_STATE_DESCRIPTOR);
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void eventMatchesOnlyAfterItsCustomersRuleIsBroadcast() throws Exception {
        RuleUpdate upsert = new RuleUpdate(RuleUpdate.Action.UPSERT, "cust-1", "rule-1",
                new AndExpression(List.of(new LeafCondition("region", ConditionOp.EQ, "us-east"))));
        harness.processBroadcastElement(upsert, 0L);

        RawEvent matching = new RawEvent("cust-1", "log-1", new java.util.HashMap<>(Map.of("region", "us-east")));
        harness.processElement(matching, 0L);

        List<Match> matches = harness.extractOutputValues();
        assertEquals(1, matches.size());
        assertEquals("cust-1", matches.get(0).getCustomerId());
        assertEquals("rule-1", matches.get(0).getRuleId());
    }

    @Test
    void oneCustomersRuleNeverMatchesAnotherCustomersEvent() throws Exception {
        RuleUpdate upsert = new RuleUpdate(RuleUpdate.Action.UPSERT, "cust-1", "rule-1",
                new AndExpression(List.of(new LeafCondition("region", ConditionOp.EQ, "us-east"))));
        harness.processBroadcastElement(upsert, 0L);

        // same field/value, but a DIFFERENT customer, who has no rules of their own
        RawEvent otherCustomerEvent = new RawEvent("cust-2", "log-2", new java.util.HashMap<>(Map.of("region", "us-east")));
        harness.processElement(otherCustomerEvent, 0L);

        assertTrue(harness.extractOutputValues().isEmpty());
    }

    @Test
    void deleteRemovesTheRuleFromBroadcastState() throws Exception {
        RuleUpdate upsert = new RuleUpdate(RuleUpdate.Action.UPSERT, "cust-1", "rule-1",
                new AndExpression(List.of(new LeafCondition("region", ConditionOp.EQ, "us-east"))));
        harness.processBroadcastElement(upsert, 0L);

        RuleUpdate delete = new RuleUpdate(RuleUpdate.Action.DELETE, "cust-1", "rule-1", null);
        harness.processBroadcastElement(delete, 1L);

        RawEvent event = new RawEvent("cust-1", "log-1", new java.util.HashMap<>(Map.of("region", "us-east")));
        harness.processElement(event, 1L);

        assertTrue(harness.extractOutputValues().isEmpty());
    }
}
