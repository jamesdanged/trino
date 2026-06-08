/*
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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableMap;
import io.airlift.http.server.testing.TestingHttpServer;
import io.trino.Session;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.rest.DelegatingRestSessionCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Files;
import java.nio.file.Path;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.plugin.iceberg.catalog.rest.RestCatalogTestUtils.backendCatalog;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Verifies {@code iceberg.fallback-catalog-name} on a REST (Polaris) catalog: queries land in the REST catalog, and a
 * relation (table or view) that does not exist there is redirected to a fallback Iceberg catalog (here a non-REST,
 * Hive-metastore-backed catalog). Models a migration where clients point at the REST catalog while some tables still
 * live in the legacy catalog.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestIcebergFallbackCatalogRedirection
        extends AbstractTestQueryFramework
{
    private static final String REST_CATALOG = "iceberg_polaris";
    private static final String FALLBACK_CATALOG = "iceberg_hive";
    private static final String SCHEMA = "test_schema";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog(REST_CATALOG)
                .setSchema(SCHEMA)
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();

        // REST (Polaris-style) catalog that clients point at.
        Path warehouseLocation = Files.createTempDirectory(null);
        closeAfterClass(() -> deleteRecursively(warehouseLocation, ALLOW_INSECURE));
        JdbcCatalog backend = closeAfterClass((JdbcCatalog) backendCatalog(warehouseLocation));
        DelegatingRestSessionCatalog delegatingCatalog = DelegatingRestSessionCatalog.builder()
                .delegate(backend)
                .build();
        TestingHttpServer restServer = delegatingCatalog.testServer();
        restServer.start();
        closeAfterClass(restServer::stop);

        queryRunner.installPlugin(new IcebergPlugin());

        // Primary catalog: REST-backed Iceberg, redirecting to the fallback (non-REST) catalog when a relation is absent.
        queryRunner.createCatalog(
                REST_CATALOG,
                "iceberg",
                ImmutableMap.of(
                        "iceberg.catalog.type", "rest",
                        "iceberg.rest-catalog.uri", restServer.getBaseUrl().toString(),
                        "iceberg.fallback-catalog-name", FALLBACK_CATALOG,
                        "fs.hadoop.enabled", "true"));

        // Fallback catalog: file-metastore-backed Iceberg (not using REST).
        Path fileMetastoreDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
        queryRunner.createCatalog(
                FALLBACK_CATALOG,
                "iceberg",
                ImmutableMap.of(
                        "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                        "hive.metastore.catalog.dir", fileMetastoreDirectory.toString(),
                        "fs.hadoop.enabled", "true"));

        queryRunner.execute("CREATE SCHEMA " + REST_CATALOG + "." + SCHEMA);
        queryRunner.execute("CREATE SCHEMA " + FALLBACK_CATALOG + "." + SCHEMA);

        return queryRunner;
    }

    @AfterAll
    public void cleanup()
    {
        assertQuerySucceeds("DROP SCHEMA IF EXISTS " + REST_CATALOG + "." + SCHEMA);
        assertQuerySucceeds("DROP SCHEMA IF EXISTS " + FALLBACK_CATALOG + "." + SCHEMA);
    }

    @Test
    void testReadAndWriteRedirectToFallbackWhenRelationAbsentInRest()
    {
        String table = "legacy_" + randomNameSuffix();
        // Table physically exists only in the fallback (non-REST) catalog.
        assertUpdate("CREATE TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table + " (id integer, name varchar)");
        try {
            // INSERT through the REST catalog redirects to the fallback.
            assertUpdate("INSERT INTO " + REST_CATALOG + "." + SCHEMA + "." + table + " VALUES (1, 'one')", 1);
            // SELECT through the REST catalog also redirects.
            assertQuery("SELECT * FROM " + REST_CATALOG + "." + SCHEMA + "." + table, "VALUES (1, 'one')");
            // The write actually landed in the fallback catalog.
            assertQuery("SELECT * FROM " + FALLBACK_CATALOG + "." + SCHEMA + "." + table, "VALUES (1, 'one')");
        }
        finally {
            assertQuerySucceeds("DROP TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table);
        }
    }

    @Test
    void testRestTableIsServedLocally()
    {
        String table = "shared_" + randomNameSuffix();
        // Same table name in both catalogs, with different data; the REST copy is served and the fallback is not consulted.
        assertUpdate("CREATE TABLE " + REST_CATALOG + "." + SCHEMA + "." + table + " AS SELECT 1 id", 1);
        assertUpdate("CREATE TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table + " AS SELECT 2 id", 1);
        try {
            assertQuery("SELECT * FROM " + REST_CATALOG + "." + SCHEMA + "." + table, "VALUES 1");
        }
        finally {
            assertQuerySucceeds("DROP TABLE " + REST_CATALOG + "." + SCHEMA + "." + table);
            assertQuerySucceeds("DROP TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table);
        }
    }

    @Test
    void testRestViewIsServedLocallyAndNotRedirected()
    {
        // A view that exists only in the REST catalog must be served there, not redirected to the fallback catalog
        // (relation existence covers views, not only tables).
        String view = "view_" + randomNameSuffix();
        assertUpdate("CREATE VIEW " + REST_CATALOG + "." + SCHEMA + "." + view + " AS SELECT 42 id");
        try {
            assertQuery("SELECT * FROM " + REST_CATALOG + "." + SCHEMA + "." + view, "VALUES 42");
        }
        finally {
            assertQuerySucceeds("DROP VIEW " + REST_CATALOG + "." + SCHEMA + "." + view);
        }
    }

    @Test
    void testMissingRelationInBothCatalogsFails()
    {
        // The relation is absent from both catalogs: redirection resolves to the fallback, whose target does not exist.
        assertQueryFails(
                "SELECT * FROM " + REST_CATALOG + "." + SCHEMA + ".does_not_exist_" + randomNameSuffix(),
                ".* does not exist");
    }
}
