package com.filterroute.process;

import com.filterroute.model.Match;
import com.filterroute.model.RawEvent;
import com.filterroute.model.RuleUpdate;
import com.filterroute.rules.CompiledRule;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * The core mechanism (see the root README's "customer-scoped matching" decision):
 * broadcast state holds every customer's rules, keyed by customer_id, but each
 * incoming event only ever looks up and evaluates its own customer's 3-20
 * rules - never the full per-region rule set.
 */
public class CustomerScopedRuleMatchFunction
        extends KeyedBroadcastProcessFunction<String, RawEvent, RuleUpdate, Match> {

    private static final Logger LOG = LoggerFactory.getLogger(CustomerScopedRuleMatchFunction.class);

    public static final MapStateDescriptor<String, List<CompiledRule>> RULES_STATE_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "rules-by-customer",
                    TypeInformation.of(String.class),
                    TypeInformation.of(new org.apache.flink.api.common.typeinfo.TypeHint<List<CompiledRule>>() {}));

    @Override
    public void processElement(RawEvent event, ReadOnlyContext ctx, Collector<Match> out) throws Exception {
        List<CompiledRule> customerRules = ctx.getBroadcastState(RULES_STATE_DESCRIPTOR).get(event.getCustomerId());
        if (customerRules == null || customerRules.isEmpty()) {
            return;
        }
        for (CompiledRule rule : customerRules) {
            if (rule.matches(event)) {
                out.collect(new Match(event.getCustomerId(), rule.getRuleId(), event.getLogId(), event.getFields()));
            }
        }
    }

    @Override
    public void processBroadcastElement(RuleUpdate update, Context ctx, Collector<Match> out) throws Exception {
        var state = ctx.getBroadcastState(RULES_STATE_DESCRIPTOR);
        List<CompiledRule> existing = state.get(update.getCustomerId());
        List<CompiledRule> updated = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
        updated.removeIf(r -> r.getRuleId().equals(update.getRuleId()));

        if (update.getAction() == RuleUpdate.Action.UPSERT) {
            updated.add(new CompiledRule(update.getRuleId(), update.getCustomerId(), update.getExpression()));
        }

        state.put(update.getCustomerId(), updated);
        LOG.info("Applied {} for customer={} rule={} - now {} active rule(s) for this customer",
                update.getAction(), update.getCustomerId(), update.getRuleId(), updated.size());
    }
}
