package com.filterroute.rules;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.filterroute.model.RawEvent;

import java.io.Serializable;

/**
 * A rule's compiled predicate, as an expression tree - real rules seen so far
 * (see the root README) are AND of comparisons, but some (e.g. an "unscoped or
 * matches this specific scope" clause) need actual OR/nested-AND, which a flat
 * ANDed condition list can't express.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = LeafCondition.class, name = "LEAF"),
        @JsonSubTypes.Type(value = AndExpression.class, name = "AND"),
        @JsonSubTypes.Type(value = OrExpression.class, name = "OR"),
        @JsonSubTypes.Type(value = NotExpression.class, name = "NOT")
})
public interface RuleExpression extends Serializable {
    boolean test(RawEvent event);
}
