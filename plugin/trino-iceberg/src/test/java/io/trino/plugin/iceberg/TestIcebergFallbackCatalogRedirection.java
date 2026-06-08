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
 * Verifies {@code iceberg.fallback-catalog-name}: an Iceberg catalog redirects to another Iceberg
 * catalog when a referenced table is not found locally. Models a migration where clients keep
 * pointing at a Hive-metastore-backed Iceberg catalog while tables move to a REST (Polaris) catalog.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestIcebergFallbackCatalogRedirection
        extends AbstractTestQueryFramework
{
    private static final String PRIMARY_CATALOG = "iceberg_hive";
    private static final String FALLBACK_CATALOG = "iceberg_polaris";
    private static final String SCHEMA = "test_schema";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog(PRIMARY_CATALOG)
                .setSchema(SCHEMA)
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();

        // REST (Polaris-style) backend serving as the migration target / fallback catalog.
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

        // Primary catalog: file-metastore-backed Iceberg, redirecting to the fallback when a table is absent.
        Path fileMetastoreDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
        queryRunner.createCatalog(
                PRIMARY_CATALOG,
                "iceberg",
                ImmutableMap.of(
                        "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                        "hive.metastore.catalog.dir", fileMetastoreDirectory.toString(),
                        "iceberg.fallback-catalog-name", FALLBACK_CATALOG,
                        "fs.hadoop.enabled", "true"));

        // Fallback catalog: REST-backed Iceberg.
        queryRunner.createCatalog(
                FALLBACK_CATALOG,
                "iceberg",
                ImmutableMap.of(
                        "iceberg.catalog.type", "rest",
                        "iceberg.rest-catalog.uri", restServer.getBaseUrl().toString(),
                        "fs.hadoop.enabled", "true"));

        queryRunner.execute("CREATE SCHEMA " + PRIMARY_CATALOG + "." + SCHEMA);
        queryRunner.execute("CREATE SCHEMA " + FALLBACK_CATALOG + "." + SCHEMA);

        return queryRunner;
    }

    @AfterAll
    public void cleanup()
    {
        assertQuerySucceeds("DROP SCHEMA IF EXISTS " + PRIMARY_CATALOG + "." + SCHEMA);
        assertQuerySucceeds("DROP SCHEMA IF EXISTS " + FALLBACK_CATALOG + "." + SCHEMA);
    }

    @Test
    void testReadAndWriteRedirectToFallbackWhenTableAbsentLocally()
    {
        String table = "migrated_" + randomNameSuffix();
        // Table physically exists only in the fallback catalog.
        assertUpdate("CREATE TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table + " (id integer, name varchar)");
        try {
            // INSERT through the primary catalog redirects to the fallback.
            assertUpdate("INSERT INTO " + PRIMARY_CATALOG + "." + SCHEMA + "." + table + " VALUES (1, 'one')", 1);
            // SELECT through the primary catalog also redirects.
            assertQuery("SELECT * FROM " + PRIMARY_CATALOG + "." + SCHEMA + "." + table, "VALUES (1, 'one')");
            // The write actually landed in the fallback catalog.
            assertQuery("SELECT * FROM " + FALLBACK_CATALOG + "." + SCHEMA + "." + table, "VALUES (1, 'one')");
        }
        finally {
            assertQuerySucceeds("DROP TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table);
        }
    }

    @Test
    void testLocalTableIsNotRedirected()
    {
        String table = "shared_" + randomNameSuffix();
        // Same table name in both catalogs, with different data; the local copy must win.
        assertUpdate("CREATE TABLE " + PRIMARY_CATALOG + "." + SCHEMA + "." + table + " AS SELECT 1 id", 1);
        assertUpdate("CREATE TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table + " AS SELECT 2 id", 1);
        try {
            assertQuery("SELECT * FROM " + PRIMARY_CATALOG + "." + SCHEMA + "." + table, "VALUES 1");
        }
        finally {
            assertQuerySucceeds("DROP TABLE " + PRIMARY_CATALOG + "." + SCHEMA + "." + table);
            assertQuerySucceeds("DROP TABLE " + FALLBACK_CATALOG + "." + SCHEMA + "." + table);
        }
    }

    @Test
    void testMissingTableInBothCatalogsFails()
    {
        // The table is absent from both catalogs: redirection resolves to the fallback, whose target does not exist.
        assertQueryFails(
                "SELECT * FROM " + PRIMARY_CATALOG + "." + SCHEMA + ".does_not_exist_" + randomNameSuffix(),
                ".* does not exist");
    }
}
