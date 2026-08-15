package com.filterroute.rules;

/**
 * Mirrors the comparison/existence checks actually seen in real ADX/KQL rule
 * examples (e.g. `in (...)`, `isnotempty(dst)`, `isempty(environment_id)`).
 */
public enum ConditionOp {
    EQ,
    NEQ,
    GT,
    GTE,
    LT,
    LTE,
    IN,
    IS_EMPTY,
    IS_NOT_EMPTY
}
