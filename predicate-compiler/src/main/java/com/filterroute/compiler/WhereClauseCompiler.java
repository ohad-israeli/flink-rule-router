package com.filterroute.compiler;

import com.filterroute.compiler.Tokenizer.Token;
import com.filterroute.compiler.Tokenizer.TokenType;
import com.filterroute.compiler.model.AndExpression;
import com.filterroute.compiler.model.ConditionOp;
import com.filterroute.compiler.model.LeafCondition;
import com.filterroute.compiler.model.NotExpression;
import com.filterroute.compiler.model.OrExpression;
import com.filterroute.compiler.model.RuleExpression;

import java.util.ArrayList;
import java.util.List;

/**
 * Compiles a SQL-like WHERE-clause string into the RuleExpression tree
 * flink-app evaluates - e.g.
 *
 *   action IN ('Drop','Reject') AND isnotempty(orig)
 *
 * Recursive-descent, standard precedence (OR lowest, then AND, then NOT):
 *
 *   expr      := orExpr
 *   orExpr    := andExpr (OR andExpr)*
 *   andExpr   := notExpr (AND notExpr)*
 *   notExpr   := NOT notExpr | primary
 *   primary   := '(' expr ')' | condition
 *   condition := field op value
 *              | field IN '(' value (',' value)* ')'
 *              | 'isempty' '(' field ')' | 'isnotempty' '(' field ')'
 *              | field IS EMPTY | field IS NOT EMPTY
 *   field     := identifier ('.' identifier)*
 *   op        := '=' | '!=' | '>' | '>=' | '<' | '<='
 *
 * Deliberately covers exactly what the two real KQL rules this was built
 * against need - not a general SQL grammar. See the root README
 * "Limitations" for what's NOT covered (regex, string functions, joins).
 */
public class WhereClauseCompiler {

    private final List<Token> tokens;
    private int pos = 0;

    private WhereClauseCompiler(List<Token> tokens) {
        this.tokens = tokens;
    }

    public static RuleExpression compile(String whereClause) {
        List<Token> tokens = new Tokenizer(whereClause).tokenize();
        WhereClauseCompiler parser = new WhereClauseCompiler(tokens);
        RuleExpression result = parser.parseExpr();
        parser.expect(TokenType.EOF);
        return result;
    }

    private RuleExpression parseExpr() {
        return parseOr();
    }

    private RuleExpression parseOr() {
        List<RuleExpression> operands = new ArrayList<>();
        operands.add(parseAnd());
        while (check(TokenType.OR)) {
            advance();
            operands.add(parseAnd());
        }
        return operands.size() == 1 ? operands.get(0) : new OrExpression(operands);
    }

    private RuleExpression parseAnd() {
        List<RuleExpression> operands = new ArrayList<>();
        operands.add(parseNot());
        while (check(TokenType.AND)) {
            advance();
            operands.add(parseNot());
        }
        return operands.size() == 1 ? operands.get(0) : new AndExpression(operands);
    }

    private RuleExpression parseNot() {
        if (check(TokenType.NOT)) {
            advance();
            return new NotExpression(parseNot());
        }
        return parsePrimary();
    }

    private RuleExpression parsePrimary() {
        if (check(TokenType.LPAREN)) {
            advance();
            RuleExpression inner = parseExpr();
            expect(TokenType.RPAREN);
            return inner;
        }
        return parseCondition();
    }

    private RuleExpression parseCondition() {
        // isempty(field) / isnotempty(field) - function-call form, matching the
        // real KQL syntax directly rather than only the "field IS EMPTY" form.
        if (check(TokenType.IDENTIFIER) && (peekText().equalsIgnoreCase("isempty") || peekText().equalsIgnoreCase("isnotempty"))) {
            boolean negated = peekText().equalsIgnoreCase("isnotempty");
            advance();
            expect(TokenType.LPAREN);
            String field = expect(TokenType.IDENTIFIER).text();
            expect(TokenType.RPAREN);
            return new LeafCondition(field, negated ? ConditionOp.IS_NOT_EMPTY : ConditionOp.IS_EMPTY, null);
        }

        String field = expect(TokenType.IDENTIFIER).text();

        if (check(TokenType.IN)) {
            advance();
            expect(TokenType.LPAREN);
            List<Object> values = new ArrayList<>();
            values.add(parseValue());
            while (check(TokenType.COMMA)) {
                advance();
                values.add(parseValue());
            }
            expect(TokenType.RPAREN);
            return new LeafCondition(field, ConditionOp.IN, values);
        }

        if (check(TokenType.IS)) {
            advance();
            if (check(TokenType.NOT)) {
                advance();
                expectKeyword(TokenType.EMPTY, "EMPTY");
                return new LeafCondition(field, ConditionOp.IS_NOT_EMPTY, null);
            }
            expectKeyword(TokenType.EMPTY, "EMPTY");
            return new LeafCondition(field, ConditionOp.IS_EMPTY, null);
        }

        Token opToken = expect(TokenType.OP);
        Object value = parseValue();
        return new LeafCondition(field, mapOp(opToken.text()), value);
    }

    private Object parseValue() {
        if (check(TokenType.STRING)) {
            return advance().text();
        }
        if (check(TokenType.NUMBER)) {
            String text = advance().text();
            return text.contains(".") ? (Object) Double.parseDouble(text) : (Object) Long.parseLong(text);
        }
        throw new IllegalArgumentException("Expected a value at token " + peek());
    }

    private static ConditionOp mapOp(String op) {
        return switch (op) {
            case "=" -> ConditionOp.EQ;
            case "!=" -> ConditionOp.NEQ;
            case ">" -> ConditionOp.GT;
            case ">=" -> ConditionOp.GTE;
            case "<" -> ConditionOp.LT;
            case "<=" -> ConditionOp.LTE;
            default -> throw new IllegalArgumentException("Unknown operator: " + op);
        };
    }

    private Token peek() {
        return tokens.get(pos);
    }

    private String peekText() {
        return tokens.get(pos).text();
    }

    private boolean check(TokenType type) {
        return tokens.get(pos).type() == type;
    }

    private Token advance() {
        return tokens.get(pos++);
    }

    private Token expect(TokenType type) {
        Token t = tokens.get(pos);
        if (t.type() != type) {
            throw new IllegalArgumentException("Expected " + type + " but got " + t.type() + " ('" + t.text() + "') at token " + pos);
        }
        pos++;
        return t;
    }

    private void expectKeyword(TokenType type, String keyword) {
        Token t = tokens.get(pos);
        if (t.type() != type) {
            throw new IllegalArgumentException("Expected keyword " + keyword + " but got '" + t.text() + "' at token " + pos);
        }
        pos++;
    }
}
