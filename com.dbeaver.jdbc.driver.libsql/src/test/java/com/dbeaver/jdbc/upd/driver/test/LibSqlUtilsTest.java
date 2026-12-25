/*
 * DBeaver - Universal Database Manager
 * Copyright (C) 2010-2025 DBeaver Corp
 *
 * All Rights Reserved.
 *
 * NOTICE:  All information contained herein is, and remains
 * the property of DBeaver Corp and its suppliers, if any.
 * The intellectual and technical concepts contained
 * herein are proprietary to DBeaver Corp and its suppliers
 * and may be covered by U.S. and Foreign Patents,
 * patents in process, and are protected by trade secret or copyright law.
 * Dissemination of this information or reproduction of this material
 * is strictly forbidden unless prior written permission is obtained
 * from DBeaver Corp.
 */
package com.dbeaver.jdbc.upd.driver.test;

import com.dbeaver.jdbc.driver.libsql.LibSqlException;
import com.dbeaver.jdbc.driver.libsql.LibSqlUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class LibSqlUtilsTest {

    @Test
    public void testFormatUrl() throws LibSqlException {
        Assertions.assertThrows(
            LibSqlException.class,
            () -> LibSqlUtils.validateAndFormatUrl("localhost")
        );
        Assertions.assertThrows(
            LibSqlException.class,
            () -> LibSqlUtils.validateAndFormatUrl("http://localhost")
        );

        assertUrlFormat("jdbc:dbeaver:libsql:http://localhost", "http://localhost");
        assertUrlFormat("jdbc:dbeaver:libsql:https://localhost", "https://localhost");
        assertUrlFormat("jdbc:dbeaver:libsql:http://localhost:8080", "http://localhost:8080");
        assertUrlFormat("jdbc:dbeaver:libsql:libsql://localhost", "https://localhost");
        assertUrlFormat("libsql://turso.url.my-hostname-1", "https://turso.url.my-hostname-1");
        assertUrlFormat("libsql://turso.url.my-hostname-1:8080", "https://turso.url.my-hostname-1:8080");
    }

    private void assertUrlFormat(String input, String expected) throws LibSqlException {
        Assertions.assertEquals(expected, LibSqlUtils.validateAndFormatUrl(input));
    }

    @Test
    public void testEscape() {
        // No quote: returned unchanged.
        Assertions.assertEquals("table", LibSqlUtils.escape("table"));
        Assertions.assertEquals("", LibSqlUtils.escape(""));

        // Every single quote must be doubled, wherever it sits.
        Assertions.assertEquals("''", LibSqlUtils.escape("'"));
        Assertions.assertEquals("a''b", LibSqlUtils.escape("a'b"));
        Assertions.assertEquals("''ab", LibSqlUtils.escape("'ab"));
        Assertions.assertEquals("ab''", LibSqlUtils.escape("ab'"));

        // Regression: a quote at index 1 used to be returned un-escaped
        // (guard was `== 1` instead of `== -1`), letting the quote close the
        // surrounding SQL string literal in concatenated metadata queries.
        Assertions.assertEquals("x''", LibSqlUtils.escape("x'"));
        Assertions.assertEquals("x'' OR ''1''=''1", LibSqlUtils.escape("x' OR '1'='1"));
    }

    @Test
    public void testQuote() {
        Assertions.assertEquals("'table'", LibSqlUtils.quote("table"));
        Assertions.assertEquals("''", LibSqlUtils.quote(""));
        Assertions.assertEquals("'x'''", LibSqlUtils.quote("x'"));
        Assertions.assertEquals("null", LibSqlUtils.quote(null));
    }
}