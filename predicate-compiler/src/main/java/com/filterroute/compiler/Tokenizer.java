package com.filterroute.compiler;

import java.util.ArrayList;
import java.util.List;

/**
 * Lexer for the WHERE-clause DSL. Deliberately small - covers exactly the
 * constructs seen in the two real KQL rules this was built against
 * (equality/range/IN/empty-checks, AND/OR/NOT with parens, dotted field
 * paths) - not a general SQL grammar. Extend as real rules demand more
 * (regex, string functions, etc. - see the root README limitations).
 */
class Tokenizer {

    enum TokenType { IDENTIFIER, STRING, NUMBER, AND, OR, NOT, IN, IS, EMPTY, LPAREN, RPAREN, COMMA, OP, EOF }

    record Token(TokenType type, String text) {
    }

    private final String input;
    private int pos = 0;

    Tokenizer(String input) {
        this.input = input;
    }

    List<Token> tokenize() {
        List<Token> tokens = new ArrayList<>();
        while (true) {
            skipWhitespace();
            if (pos >= input.length()) {
                tokens.add(new Token(TokenType.EOF, ""));
                break;
            }
            char c = input.charAt(pos);
            if (c == '(') {
                tokens.add(new Token(TokenType.LPAREN, "("));
                pos++;
            } else if (c == ')') {
                tokens.add(new Token(TokenType.RPAREN, ")"));
                pos++;
            } else if (c == ',') {
                tokens.add(new Token(TokenType.COMMA, ","));
                pos++;
            } else if (c == '\'' || c == '"') {
                tokens.add(readString(c));
            } else if (Character.isDigit(c)) {
                tokens.add(readNumber());
            } else if (c == '!' && peek(1) == '=') {
                tokens.add(new Token(TokenType.OP, "!="));
                pos += 2;
            } else if (c == '>' && peek(1) == '=') {
                tokens.add(new Token(TokenType.OP, ">="));
                pos += 2;
            } else if (c == '<' && peek(1) == '=') {
                tokens.add(new Token(TokenType.OP, "<="));
                pos += 2;
            } else if (c == '=') {
                tokens.add(new Token(TokenType.OP, "="));
                pos++;
            } else if (c == '>') {
                tokens.add(new Token(TokenType.OP, ">"));
                pos++;
            } else if (c == '<') {
                tokens.add(new Token(TokenType.OP, "<"));
                pos++;
            } else if (Character.isLetter(c) || c == '_') {
                tokens.add(readIdentifierOrKeyword());
            } else {
                throw new IllegalArgumentException(
                        "Unexpected character '" + c + "' at position " + pos + " in: " + input);
            }
        }
        return tokens;
    }

    private char peek(int ahead) {
        int i = pos + ahead;
        return i < input.length() ? input.charAt(i) : '\0';
    }

    private void skipWhitespace() {
        while (pos < input.length() && Character.isWhitespace(input.charAt(pos))) {
            pos++;
        }
    }

    private Token readString(char quote) {
        pos++; // opening quote
        StringBuilder sb = new StringBuilder();
        while (pos < input.length() && input.charAt(pos) != quote) {
            sb.append(input.charAt(pos));
            pos++;
        }
        if (pos >= input.length()) {
            throw new IllegalArgumentException("Unterminated string literal in: " + input);
        }
        pos++; // closing quote
        return new Token(TokenType.STRING, sb.toString());
    }

    private Token readNumber() {
        int start = pos;
        while (pos < input.length() && (Character.isDigit(input.charAt(pos)) || input.charAt(pos) == '.')) {
            pos++;
        }
        return new Token(TokenType.NUMBER, input.substring(start, pos));
    }

    private Token readIdentifierOrKeyword() {
        int start = pos;
        while (pos < input.length()
                && (Character.isLetterOrDigit(input.charAt(pos)) || input.charAt(pos) == '_' || input.charAt(pos) == '.')) {
            pos++;
        }
        String text = input.substring(start, pos);
        return switch (text.toUpperCase()) {
            case "AND" -> new Token(TokenType.AND, text);
            case "OR" -> new Token(TokenType.OR, text);
            case "NOT" -> new Token(TokenType.NOT, text);
            case "IN" -> new Token(TokenType.IN, text);
            case "IS" -> new Token(TokenType.IS, text);
            case "EMPTY" -> new Token(TokenType.EMPTY, text);
            default -> new Token(TokenType.IDENTIFIER, text);
        };
    }
}
