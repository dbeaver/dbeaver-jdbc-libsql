/*
 * DBeaver - Universal Database Manager
 * Copyright (C) 2010-2026 DBeaver Corp and others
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
package com.dbeaver.jdbc.driver.libsql;

import com.google.gson.Gson;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Checks string literals in metadata queries built for names which contain an apostrophe.
 */
public class LibSqlMetaDataQuoteTest {
    private static final String TABLE_LIST_QUERY = "select name from sqlite_schema";

    /** Rows to return, by a fragment of the query. Other queries return no rows. */
    private final Map<String, Object[][]> responses = new LinkedHashMap<>();
    private volatile String lastQuery;
    private HttpServer server;

    @BeforeEach
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String query = JsonParser.parseString(body).getAsJsonObject().getAsJsonArray("statements").get(0).getAsString();
            lastQuery = query;
            Object[][] rows = responses.entrySet().stream()
                .filter(e -> query.contains(e.getKey()))
                .map(Map.Entry::getValue)
                .findFirst().orElse(new Object[0][]);
            List<String> columns = List.of("c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8");
            byte[] response = new Gson()
                .toJson(List.of(Map.of("results", Map.of("columns", columns, "rows", rows))))
                .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) {
                output.write(response);
            } finally {
                exchange.close();
            }
        });
        server.start();
    }

    @AfterEach
    public void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void tableNameIsEscapedInColumns() throws Exception {
        assertLastQueryContains(metaData -> metaData.getColumns(null, null, "x'", null), "name='x''')");
    }

    @Test
    public void tableNameIsEscapedInImportedKeys() throws Exception {
        assertLastQueryContains(
            metaData -> metaData.getImportedKeys(null, null, "x'"),
            "select null as PKTABLE_CAT, null as PKTABLE_SCHEM, ",
            "null as FKTABLE_CAT, null as FKTABLE_SCHEM, 'x''' as FKTABLE_NAME, ");
    }

    @Test
    public void tableNameIsEscapedInExportedKeys() throws Exception {
        addTable("x'", "CREATE TABLE \"x'\" (id INTEGER, PRIMARY KEY (id))");
        responses.put(TABLE_LIST_QUERY, new Object[][] {{"x'"}});
        assertLastQueryContains(
            metaData -> metaData.getExportedKeys(null, null, "x'"),
            "'x''' as PKTABLE_NAME, ");
    }

    @Test
    public void tableNamesAreEscapedInCrossReference() throws Exception {
        assertLastQueryContains(
            metaData -> metaData.getCrossReference(null, null, "x'", null, null, "y'"),
            "select null as PKTABLE_CAT, null as PKTABLE_SCHEM, 'x''' as PKTABLE_NAME, ",
            "null as FKTABLE_CAT, null as FKTABLE_SCHEM, 'y''' as FKTABLE_NAME, ");
    }

    @Test
    public void primaryKeyNameIsEscapedOnce() throws Exception {
        addTable("parent", "CREATE TABLE parent (id INTEGER, CONSTRAINT \"it's_pk\" PRIMARY KEY (id))");
        addTable("child", "CREATE TABLE child (pid INTEGER, FOREIGN KEY (pid) REFERENCES parent (id))");
        responses.put(TABLE_LIST_QUERY, new Object[][] {{"parent"}, {"child"}});
        responses.put(
            "pragma foreign_key_list('child')",
            new Object[][] {{0, 0, "parent", "pid", "id", "NO ACTION", "NO ACTION", "NONE"}});

        assertLastQueryContains(metaData -> metaData.getPrimaryKeys(null, null, "parent"), "select 'it''s_pk' as pk, ");
        assertLastQueryContains(metaData -> metaData.getImportedKeys(null, null, "child"), "'it''s_pk' as pkn");
        assertLastQueryContains(metaData -> metaData.getExportedKeys(null, null, "parent"), "'it''s_pk' as pkn");
    }

    @Test
    public void unnamedPrimaryKeyHasNullName() throws Exception {
        addTable("parent", "CREATE TABLE parent (id INTEGER, PRIMARY KEY (id))");
        assertLastQueryContains(metaData -> metaData.getPrimaryKeys(null, null, "parent"), "select null as pk, ");
    }

    private void addTable(String name, String ddl) {
        responses.put("lower(name) = lower('" + name.replace("'", "''") + "')", new Object[][] {{ddl}});
    }

    private void assertLastQueryContains(MetaDataCall call, String... fragments) throws Exception {
        String url = "jdbc:dbeaver:libsql:http://127.0.0.1:" + server.getAddress().getPort();
        try (Connection connection = new LibSqlDriver().connect(url, new Properties())) {
            call.execute(connection.getMetaData());
        }
        for (String fragment : fragments) {
            Assertions.assertTrue(lastQuery.contains(fragment), () -> "Expected <" + fragment + "> in: " + lastQuery);
        }
    }

    @FunctionalInterface
    private interface MetaDataCall {
        void execute(DatabaseMetaData metaData) throws SQLException;
    }
}
