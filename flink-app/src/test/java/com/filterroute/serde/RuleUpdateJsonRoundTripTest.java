package com.filterroute.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.filterroute.model.RawEvent;
import com.filterroute.model.RuleUpdate;
import com.filterroute.rules.AndExpression;
import com.filterroute.rules.ConditionOp;
import com.filterroute.rules.LeafCondition;
import com.filterroute.rules.OrExpression;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The nested AND/OR/LEAF tree needs Jackson polymorphic (de)serialization
 * (@JsonTypeInfo on RuleExpression) to survive a trip through JSON exactly as
 * it would over the filter-control topic - this is that check, using the
 * query-2-shaped OR-of-scopes-or-unscoped rule as the nested case.
 */
class RuleUpdateJsonRoundTripTest {

    @Test
    void nestedExpressionSurvivesJsonRoundTrip() throws Exception {
        RuleUpdate original = new RuleUpdate(
                RuleUpdate.Action.UPSERT,
                "cust-1",
                "rule-1",
                new AndExpression(List.of(
                        new LeafCondition("action", ConditionOp.IN, List.of("Drop", "Reject")),
                        new OrExpression(List.of(
                                new LeafCondition("environment_id", ConditionOp.IN, List.of("env-2")),
                                new LeafCondition("environment_id", ConditionOp.IS_EMPTY, null)
                        ))
                ))
        );

        ObjectMapper mapper = new ObjectMapper();
        byte[] json = mapper.writeValueAsBytes(original);
        RuleUpdate roundTripped = new RuleUpdateDeserializationSchema().deserialize(json);

        RawEvent matchingEvent = new RawEvent("cust-1", "log-1",
                Map.of("action", "Drop", "environment_id", "env-2"));
        RawEvent nonMatchingEvent = new RawEvent("cust-1", "log-1",
                Map.of("action", "Accept", "environment_id", "env-2"));

        assertTrue(roundTripped.getExpression().test(matchingEvent));
        assertTrue(!roundTripped.getExpression().test(nonMatchingEvent));
    }
}
