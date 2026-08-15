package com.filterroute.rules;

import com.filterroute.model.RawEvent;

import java.io.Serializable;

/**
 * A single customer's compiled rule - a predefined template and a custom rule
 * are the same shape once compiled (see the root README's key decisions).
 */
public class CompiledRule implements Serializable {

    private String ruleId;
    private String customerId;
    private RuleExpression expression;

    public CompiledRule() {
    }

    public CompiledRule(String ruleId, String customerId, RuleExpression expression) {
        this.ruleId = ruleId;
        this.customerId = customerId;
        this.expression = expression;
    }

    public boolean matches(RawEvent event) {
        return expression.test(event);
    }

    public String getRuleId() {
        return ruleId;
    }

    public void setRuleId(String ruleId) {
        this.ruleId = ruleId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public RuleExpression getExpression() {
        return expression;
    }

    public void setExpression(RuleExpression expression) {
        this.expression = expression;
    }
}
