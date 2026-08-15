package com.filterroute.compiler.model;

/** Mirrors com.filterroute.model.RuleUpdate in flink-app - the filter-control wire format. */
public class RuleUpdate {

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
