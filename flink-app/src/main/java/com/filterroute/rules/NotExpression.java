package com.filterroute.rules;

import com.filterroute.model.RawEvent;

public class NotExpression implements RuleExpression {

    private RuleExpression operand;

    public NotExpression() {
    }

    public NotExpression(RuleExpression operand) {
        this.operand = operand;
    }

    @Override
    public boolean test(RawEvent event) {
        return !operand.test(event);
    }

    public RuleExpression getOperand() {
        return operand;
    }

    public void setOperand(RuleExpression operand) {
        this.operand = operand;
    }
}
