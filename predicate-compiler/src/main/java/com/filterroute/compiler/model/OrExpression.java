package com.filterroute.compiler.model;

import java.util.List;

/** Mirrors com.filterroute.rules.OrExpression in flink-app - see RuleExpression. */
public class OrExpression implements RuleExpression {

    private List<RuleExpression> operands;

    public OrExpression() {
    }

    public OrExpression(List<RuleExpression> operands) {
        this.operands = operands;
    }

    public List<RuleExpression> getOperands() {
        return operands;
    }

    public void setOperands(List<RuleExpression> operands) {
        this.operands = operands;
    }
}
