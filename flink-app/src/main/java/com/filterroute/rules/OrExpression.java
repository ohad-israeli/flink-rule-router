package com.filterroute.rules;

import com.filterroute.model.RawEvent;

import java.util.List;

public class OrExpression implements RuleExpression {

    private List<RuleExpression> operands;

    public OrExpression() {
    }

    public OrExpression(List<RuleExpression> operands) {
        this.operands = operands;
    }

    @Override
    public boolean test(RawEvent event) {
        for (RuleExpression operand : operands) {
            if (operand.test(event)) {
                return true;
            }
        }
        return false;
    }

    public List<RuleExpression> getOperands() {
        return operands;
    }

    public void setOperands(List<RuleExpression> operands) {
        this.operands = operands;
    }
}
