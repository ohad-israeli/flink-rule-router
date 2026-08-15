package com.filterroute.compiler.model;

import java.util.List;

/** Mirrors com.filterroute.rules.AndExpression in flink-app - see RuleExpression. */
public class AndExpression implements RuleExpression {

    private List<RuleExpression> operands;

    public AndExpression() {
    }

    public AndExpression(List<RuleExpression> operands) {
        this.operands = operands;
    }

    public List<RuleExpression> getOperands() {
        return operands;
    }

    public void setOperands(List<RuleExpression> operands) {
        this.operands = operands;
    }
}
