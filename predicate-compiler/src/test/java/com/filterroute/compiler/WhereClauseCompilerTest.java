package com.filterroute.compiler;

import com.filterroute.compiler.model.AndExpression;
import com.filterroute.compiler.model.ConditionOp;
import com.filterroute.compiler.model.LeafCondition;
import com.filterroute.compiler.model.NotExpression;
import com.filterroute.compiler.model.OrExpression;
import com.filterroute.compiler.model.RuleExpression;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WhereClauseCompilerTest {

    @Test
    void simpleEquality() {
        LeafCondition leaf = assertInstanceOf(LeafCondition.class, WhereClauseCompiler.compile("region = 'us-east'"));
        assertEquals("region", leaf.getField());
        assertEquals(ConditionOp.EQ, leaf.getOp());
        assertEquals("us-east", leaf.getValue());
    }

    @Test
    void numericComparison() {
        LeafCondition leaf = assertInstanceOf(LeafCondition.class, WhereClauseCompiler.compile("amount >= 100"));
        assertEquals(ConditionOp.GTE, leaf.getOp());
        assertEquals(100L, leaf.getValue());
    }

    @Test
    void dottedFieldPath() {
        LeafCondition leaf = assertInstanceOf(LeafCondition.class,
                WhereClauseCompiler.compile("record.attack_info = 'SQL Injection Scanning Attempt'"));
        assertEquals("record.attack_info", leaf.getField());
    }

    @Test
    void inList() {
        LeafCondition leaf = assertInstanceOf(LeafCondition.class,
                WhereClauseCompiler.compile("action IN ('Drop', 'Reject')"));
        assertEquals(ConditionOp.IN, leaf.getOp());
        assertEquals(List.of("Drop", "Reject"), leaf.getValue());
    }

    @Test
    void isEmptyFunctionForm() {
        LeafCondition leaf = assertInstanceOf(LeafCondition.class, WhereClauseCompiler.compile("isnotempty(dst)"));
        assertEquals("dst", leaf.getField());
        assertEquals(ConditionOp.IS_NOT_EMPTY, leaf.getOp());
    }

    @Test
    void isEmptyKeywordForm() {
        LeafCondition leaf = assertInstanceOf(LeafCondition.class, WhereClauseCompiler.compile("environment_id IS EMPTY"));
        assertEquals(ConditionOp.IS_EMPTY, leaf.getOp());

        LeafCondition notEmpty = assertInstanceOf(LeafCondition.class, WhereClauseCompiler.compile("environment_id IS NOT EMPTY"));
        assertEquals(ConditionOp.IS_NOT_EMPTY, notEmpty.getOp());
    }

    @Test
    void andOfTwoConditions() {
        AndExpression and = assertInstanceOf(AndExpression.class,
                WhereClauseCompiler.compile("product = 'IPS' AND isnotempty(dst)"));
        assertEquals(2, and.getOperands().size());
    }

    @Test
    void notNegatesInnerExpression() {
        NotExpression not = assertInstanceOf(NotExpression.class, WhereClauseCompiler.compile("NOT (region = 'us-east')"));
        assertInstanceOf(LeafCondition.class, not.getOperand());
    }

    // query-1-shaped: product == "IPS" and tostring(record.attack_info) in (...) and isnotempty(dst)
    @Test
    void query1Shape() {
        RuleExpression compiled = WhereClauseCompiler.compile(
                "product = 'IPS' AND record.attack_info IN ('Apache Log4j Remote Code Execution (CVE-2021-44228)', 'SQL Injection Scanning Attempt') AND isnotempty(dst)");
        AndExpression and = assertInstanceOf(AndExpression.class, compiled);
        assertEquals(3, and.getOperands().size());
        assertEquals("product", ((LeafCondition) and.getOperands().get(0)).getField());
        assertEquals("record.attack_info", ((LeafCondition) and.getOperands().get(1)).getField());
        assertEquals(ConditionOp.IS_NOT_EMPTY, ((LeafCondition) and.getOperands().get(2)).getOp());
    }

    // query-2-shaped: action in (...) and isnotempty(orig) and (scoped OR unscoped)
    @Test
    void query2ShapeWithNestedOrAndFallbackAnd() {
        RuleExpression compiled = WhereClauseCompiler.compile(
                "action IN ('Drop', 'Reject') AND isnotempty(orig) AND "
                        + "(environment_id IN ('env-2') OR orig_log_server IN ('srv-1') OR orig_log_server_ip IN ('10.1.1.1') "
                        + "OR (environment_id IS EMPTY AND orig_log_server IS EMPTY AND orig_log_server_ip IS EMPTY))");

        AndExpression outer = assertInstanceOf(AndExpression.class, compiled);
        assertEquals(3, outer.getOperands().size());

        OrExpression scopeOr = assertInstanceOf(OrExpression.class, outer.getOperands().get(2));
        assertEquals(4, scopeOr.getOperands().size());

        AndExpression fallback = assertInstanceOf(AndExpression.class, scopeOr.getOperands().get(3));
        assertEquals(3, fallback.getOperands().size());
        for (Object operand : fallback.getOperands()) {
            assertEquals(ConditionOp.IS_EMPTY, ((LeafCondition) operand).getOp());
        }
    }

    @Test
    void malformedInputThrows() {
        assertThrows(IllegalArgumentException.class, () -> WhereClauseCompiler.compile("region = "));
        assertThrows(IllegalArgumentException.class, () -> WhereClauseCompiler.compile("region == 'x'"));
        assertThrows(IllegalArgumentException.class, () -> WhereClauseCompiler.compile("(region = 'x'"));
    }
}
