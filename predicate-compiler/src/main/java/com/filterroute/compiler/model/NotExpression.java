package com.filterroute.compiler.model;

/** Mirrors com.filterroute.rules.NotExpression in flink-app - see RuleExpression. */
public class NotExpression implements RuleExpression {

    private RuleExpression operand;

    public NotExpression() {
    }

    public NotExpression(RuleExpression operand) {
        this.operand = operand;
    }

    public RuleExpression getOperand() {
        return operand;
    }

    public void setOperand(RuleExpression operand) {
        this.operand = operand;
    }
}
