/*
 * Copyright © 2026 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.flinkrunner.connector.duckdb;

/** Small helpers for building DuckDB SQL text. */
final class Sql {

  private Sql() {}

  /** A DuckDB string literal, with single quotes doubled. */
  static String literal(String value) {
    return "'" + value.replace("'", "''") + "'";
  }

  /**
   * The query without the comments, whitespace and semicolons before and after it, so that it
   * starts with its first keyword and can be nested in parentheses. Empty when the query has
   * nothing else.
   *
   * <p>Comments and semicolons inside string literals, quoted identifiers and dollar-quoted strings
   * are part of the query. So is everything after a literal or block comment that never ends:
   * DuckDB then reports the error.
   */
  static String body(String query) {
    int length = query.length();
    int start = -1;
    int end = 0;
    int i = 0;
    while (i < length) {
      char c = query.charAt(i);
      int tokenEnd;
      if (Character.isWhitespace(c) || Character.isSpaceChar(c)) {
        i++;
        continue;
      } else if (query.startsWith("--", i)) {
        i = lineCommentEnd(query, i);
        continue;
      } else if (query.startsWith("/*", i)) {
        tokenEnd = blockCommentEnd(query, i);
        if (tokenEnd >= 0) {
          i = tokenEnd;
          continue;
        }
        tokenEnd = length;
      } else if (c == ';') {
        i++;
        continue;
      } else if (c == '\'') {
        tokenEnd = quotedEnd(query, i, '\'', isEscapeString(query, i));
      } else if (c == '"') {
        tokenEnd = quotedEnd(query, i, '"', false);
      } else if (c == '$' && (i == 0 || !isIdentifierPart(query.charAt(i - 1)))) {
        tokenEnd = dollarQuotedEnd(query, i);
      } else {
        tokenEnd = i + 1;
      }
      if (start < 0) {
        start = i;
      }
      end = tokenEnd;
      i = tokenEnd;
    }
    return start < 0 ? "" : query.substring(start, end);
  }

  private static int lineCommentEnd(String query, int start) {
    int i = start + 2;
    while (i < query.length() && query.charAt(i) != '\n' && query.charAt(i) != '\r') {
      i++;
    }
    return i;
  }

  // The index after a block comment, or -1 when it never ends. DuckDB nests block comments.
  private static int blockCommentEnd(String query, int start) {
    int depth = 0;
    int i = start;
    while (i < query.length()) {
      if (query.startsWith("/*", i)) {
        depth++;
        i += 2;
      } else if (query.startsWith("*/", i)) {
        depth--;
        i += 2;
        if (depth == 0) {
          return i;
        }
      } else {
        i++;
      }
    }
    return -1;
  }

  // Whether the quote at this index opens an E'...' string, where a backslash escapes a quote.
  private static boolean isEscapeString(String query, int quote) {
    return quote > 0
        && Character.toLowerCase(query.charAt(quote - 1)) == 'e'
        && (quote == 1 || !isIdentifierPart(query.charAt(quote - 2)));
  }

  // The index after a string literal or quoted identifier, which holds its quote doubled.
  private static int quotedEnd(String query, int start, char quote, boolean backslashEscapes) {
    int i = start + 1;
    while (i < query.length()) {
      char c = query.charAt(i);
      if (backslashEscapes && c == '\\') {
        i += 2;
      } else if (c != quote) {
        i++;
      } else if (i + 1 < query.length() && query.charAt(i + 1) == quote) {
        i += 2;
      } else {
        return i + 1;
      }
    }
    return query.length();
  }

  // The index after a $$...$$ or $tag$...$tag$ string, or after the dollar sign when it opens none.
  private static int dollarQuotedEnd(String query, int start) {
    int i = start + 1;
    while (i < query.length()
        && isIdentifierPart(query.charAt(i))
        && query.charAt(i) != '$'
        && !(i == start + 1 && Character.isDigit(query.charAt(i)))) {
      i++;
    }
    if (i >= query.length() || query.charAt(i) != '$') {
      return start + 1;
    }
    var delimiter = query.substring(start, i + 1);
    int close = query.indexOf(delimiter, i + 1);
    return close < 0 ? query.length() : close + delimiter.length();
  }

  private static boolean isIdentifierPart(char c) {
    return Character.isLetterOrDigit(c) || c == '_' || c == '$';
  }
}
