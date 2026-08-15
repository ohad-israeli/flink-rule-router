package com.filterroute.model;

import com.filterroute.rules.RuleExpression;

import java.io.Serializable;

/**
 * Wire format for the filter-control topic. A customer toggling a predefined
 * rule on/off, or saving a custom rule, both arrive as UPSERT; toggling off
 * (or deleting a custom rule) arrives as DELETE. This is what the predicate
 * compiler is expected to publish - see the root README's "Solution" section.
 */
public class RuleUpdate implements Serializable {

    public enum Action { UPSERT, DELETE }

    private Action action;
    private String customerId;
    private String ruleId;
    private RuleExpression expression;

    public RuleUpdate() {
    }

    public RuleUpdate(Action action, String customerId, String ruleId, RuleExpression expression) {
        this.action = action;
        this.customerId = customerId;
        this.ruleId = ruleId;
        this.expression = expression;
    }

    public Action getAction() {
        return action;
    }

    public void setAction(Action action) {
        this.action = action;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getRuleId() {
        return ruleId;
    }

    public void setRuleId(String ruleId) {
        this.ruleId = ruleId;
    }

    public RuleExpression getExpression() {
        return expression;
    }

    public void setExpression(RuleExpression expression) {
        this.expression = expression;
    }
}
