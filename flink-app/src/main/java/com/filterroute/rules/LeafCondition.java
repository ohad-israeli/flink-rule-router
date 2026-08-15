package com.filterroute.rules;

import com.filterroute.model.RawEvent;

import java.util.Collection;
import java.util.Map;
import java.util.Objects;

/**
 * One field-level comparison, e.g. `record.attack_info in (...)` or
 * `isnotempty(dst)`. {@code field} is a dotted path ("record.attack_info")
 * resolved against the event's nested field map, not just a flat top-level key -
 * real events carry nested objects (see the KQL examples in the root README).
 */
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

    @Override
    public boolean test(RawEvent event) {
        Object actual = resolve(event.getFields(), field);

        if (op == ConditionOp.IS_EMPTY) {
            return isEmpty(actual);
        }
        if (op == ConditionOp.IS_NOT_EMPTY) {
            return !isEmpty(actual);
        }
        if (actual == null) {
            return false;
        }
        switch (op) {
            case EQ:
                return looseEquals(actual, value);
            case NEQ:
                return !looseEquals(actual, value);
            case GT:
                return compareNumeric(actual, value) > 0;
            case GTE:
                return compareNumeric(actual, value) >= 0;
            case LT:
                return compareNumeric(actual, value) < 0;
            case LTE:
                return compareNumeric(actual, value) <= 0;
            case IN:
                if (value instanceof Collection<?> options) {
                    return options.stream().anyMatch(o -> looseEquals(actual, o));
                }
                return false;
            default:
                throw new IllegalStateException("Unhandled op: " + op);
        }
    }

    /** Splits on "." and walks nested maps; missing keys/non-map intermediates resolve to null. */
    static Object resolve(Map<String, Object> root, String dottedPath) {
        Object current = root;
        for (String part : dottedPath.split("\\.")) {
            if (!(current instanceof Map<?, ?> map)) {
                return null;
            }
            current = map.get(part);
        }
        return current;
    }

    private static boolean isEmpty(Object actual) {
        return actual == null || (actual instanceof String s && s.isEmpty());
    }

    private static boolean looseEquals(Object a, Object b) {
        if (a instanceof Number && b instanceof Number) {
            return ((Number) a).doubleValue() == ((Number) b).doubleValue();
        }
        return Objects.equals(String.valueOf(a), String.valueOf(b));
    }

    private static int compareNumeric(Object a, Object b) {
        double da = a instanceof Number ? ((Number) a).doubleValue() : Double.parseDouble(String.valueOf(a));
        double db = b instanceof Number ? ((Number) b).doubleValue() : Double.parseDouble(String.valueOf(b));
        return Double.compare(da, db);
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
