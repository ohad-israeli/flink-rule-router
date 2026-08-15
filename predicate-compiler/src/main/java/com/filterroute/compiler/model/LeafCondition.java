package com.filterroute.compiler.model;

/** Mirrors com.filterroute.rules.LeafCondition in flink-app - see RuleExpression. */
public class LeafCondition implements RuleExpression {

    private String field;
    private ConditionOp op;
    private Object value;

    public LeafCondition() {
    }

    public LeafCondition(String field, ConditionOp op, Object value) {
        this.field = field;
        this.op = op;
        this.value = value;
    }

    public String getField() {
        return field;
    }

    public void setField(String field) {
        this.field = field;
    }

    public ConditionOp getOp() {
        return op;
    }

    public void setOp(ConditionOp op) {
        this.op = op;
    }

    public Object getValue() {
        return value;
    }

    public void setValue(Object value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return field + " " + op + (value != null ? " " + value : "");
    }
}
