package com.filterroute.compiler.model;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Mirrors com.filterroute.rules.RuleExpression in flink-app - same
 * @JsonTypeInfo property name ("type") and subtype names (LEAF/AND/OR/NOT).
 * JSON shape is the real contract, not shared Java code; see
 * WhereClauseCompilerCrossValidationTest for the check that this module's
 * output actually deserializes and evaluates correctly against flink-app's
 * own classes.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = LeafCondition.class, name = "LEAF"),
        @JsonSubTypes.Type(value = AndExpression.class, name = "AND"),
        @JsonSubTypes.Type(value = OrExpression.class, name = "OR"),
        @JsonSubTypes.Type(value = NotExpression.class, name = "NOT")
})
public interface RuleExpression {
}
