package com.filterroute.compiler.model;

/**
 * Mirrors com.filterroute.rules.ConditionOp in flink-app. JSON shape is the
 * real contract between predicate-compiler (producer) and flink-app
 * (consumer), not shared Java code - keep this enum's names in sync with
 * that one if either changes.
 */
public enum ConditionOp {
    EQ, NEQ, GT, GTE, LT, LTE, IN, IS_EMPTY, IS_NOT_EMPTY
}
