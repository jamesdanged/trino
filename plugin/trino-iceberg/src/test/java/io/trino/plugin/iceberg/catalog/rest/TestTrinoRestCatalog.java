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
package io.trino.plugin.iceberg.catalog.rest;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.metastore.TableInfo;
import io.trino.plugin.iceberg.CommitTaskData;
import io.trino.plugin.iceberg.DefaultIcebergFileSystemFactory;
import io.trino.plugin.iceberg.IcebergMetadata;
import io.trino.plugin.iceberg.TableStatisticsWriter;
import io.trino.plugin.iceberg.catalog.BaseTrinoCatalogTest;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.Security;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog.SessionContext;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.rest.DelegatingRestSessionCatalog;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.Duration.ZERO;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.plugin.iceberg.IcebergTestUtils.TABLE_STATISTICS_READER;
import static io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.SessionType.NONE;
import static io.trino.plugin.iceberg.catalog.rest.RestCatalogTestUtils.backendCatalog;
import static io.trino.plugin.iceberg.delete.DeletionVectorWriter.UNSUPPORTED_DELETION_VECTOR_WRITER;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTrinoRestCatalog
        extends BaseTrinoCatalogTest
{
    @Override
    protected TrinoCatalog createTrinoCatalog(boolean useUniqueTableLocations)
            throws IOException
    {
        return createTrinoRestCatalog(useUniqueTableLocations, ImmutableMap.of());
    }

    @Override
    protected void createNamespaceWithProperties(TrinoCatalog catalog, String namespace, Map<String, String> properties)
    {
        catalog.createNamespace(
                SESSION,
                namespace,
                properties.entrySet().stream()
                        .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue)),
                new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
    }

    private static TrinoRestCatalog createTrinoRestCatalog(boolean useUniqueTableLocations, Map<String, String> properties)
            throws IOException
    {
        Path warehouseLocation = Files.createTempDirectory(null);
        warehouseLocation.toFile().deleteOnExit();

        String catalogName = "iceberg_rest";
        RESTSessionCatalog restSessionCatalog = DelegatingRestSessionCatalog
                .builder()
                .delegate(backendCatalog(warehouseLocation))
                .build();

        restSessionCatalog.initialize(catalogName, properties);

        return createTrinoRestCatalog(useUniqueTableLocations, restSessionCatalog, false, false);
    }

    private static TrinoRestCatalog createTrinoRestCatalog(
            boolean useUniqueTableLocations,
            RESTSessionCatalog restSessionCatalog,
            boolean nestedNamespaceEnabled,
            boolean caseInsensitiveNameMatching)
    {
        String catalogName = "iceberg_rest";
        return new TrinoRestCatalog(
                new DefaultIcebergFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY),
                restSessionCatalog,
                new CatalogName(catalogName),
                Security.NONE,
                NONE,
                ImmutableMap.of(),
                nestedNamespaceEnabled,
                "test",
                TESTING_TYPE_MANAGER,
                useUniqueTableLocations,
                caseInsensitiveNameMatching,
                EvictableCacheBuilder.newBuilder().expireAfterWrite(1000, MILLISECONDS).shareNothingWhenDisabled().build(),
                EvictableCacheBuilder.newBuilder().expireAfterWrite(1000, MILLISECONDS).shareNothingWhenDisabled().build(),
                true);
    }

    @Test
    @Override
    public void testNonLowercaseNamespace()
            throws Exception
    {
        TrinoCatalog catalog = createTrinoCatalog(false);

        String namespace = "testNonLowercaseNamespace" + randomNameSuffix();
        String schema = namespace.toLowerCase(ENGLISH);

        catalog.createNamespace(SESSION, namespace, defaultNamespaceProperties(namespace), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            assertThat(catalog.namespaceExists(SESSION, namespace)).as("catalog.namespaceExists(namespace)")
                    .isTrue();
            assertThat(catalog.namespaceExists(SESSION, schema)).as("catalog.namespaceExists(schema)")
                    .isFalse();
            assertThat(catalog.listNamespaces(SESSION)).as("catalog.listNamespaces")
                    // Catalog listNamespaces may be used as a default implementation for ConnectorMetadata.schemaExists
                    .doesNotContain(schema)
                    .contains(namespace);

            // Test with IcebergMetadata, should the ConnectorMetadata implementation behavior depend on that class
            ConnectorMetadata icebergMetadata = new IcebergMetadata(
                    PLANNER_CONTEXT.getTypeManager(),
                    jsonCodec(CommitTaskData.class),
                    catalog,
                    (_, _) -> {
                        throw new UnsupportedOperationException();
                    },
                    TABLE_STATISTICS_READER,
                    new TableStatisticsWriter(new NodeVersion("test-version")),
                    UNSUPPORTED_DELETION_VECTOR_WRITER,
                    Optional.empty(),
                    false,
                    _ -> false,
                    newDirectExecutorService(),
                    directExecutor(),
                    newDirectExecutorService(),
                    newDirectExecutorService(),
                    0,
                    ZERO);
            assertThat(icebergMetadata.schemaExists(SESSION, namespace)).as("icebergMetadata.schemaExists(namespace)")
                    .isTrue();
            assertThat(icebergMetadata.schemaExists(SESSION, schema)).as("icebergMetadata.schemaExists(schema)")
                    .isFalse();
            assertThat(icebergMetadata.listSchemaNames(SESSION)).as("icebergMetadata.listSchemaNames")
                    .doesNotContain(schema)
                    .contains(namespace);
        }
        finally {
            catalog.dropNamespace(SESSION, namespace);
        }
    }

    @Test
    public void testPrefix()
            throws Exception
    {
        TrinoCatalog catalog = createTrinoRestCatalog(false, ImmutableMap.of("prefix", "dev"));

        String namespace = "testPrefixNamespace" + randomNameSuffix();

        assertThatThrownBy(() ->
                catalog.createNamespace(
                        SESSION,
                        namespace,
                        defaultNamespaceProperties(namespace),
                        new TrinoPrincipal(PrincipalType.USER, SESSION.getUser())))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Failed to create namespace")
                .cause()
                .as("should fail as the prefix dev is not implemented for the current endpoint")
                .hasMessageContaining("Malformed request: No route for request: POST v1/dev/namespaces");
    }

    @Test
    public void testNestedListNamespacesIgnoresNamespaceDeletedDuringRecursiveListing()
    {
        TrinoCatalog catalog = createTrinoRestCatalog(false, new NamespaceDeletedDuringRecursiveListingCatalog(), true, false);

        assertThat(catalog.listNamespaces(SESSION))
                .containsExactly("ExIsTiNg", "ExIsTiNg.child");
    }

    @Test
    public void testCaseInsensitiveNamespaceLookupIgnoresNamespaceDeletedDuringRecursiveListing()
    {
        TrinoCatalog catalog = createTrinoRestCatalog(false, new NamespaceDeletedDuringRecursiveListingCatalog(), false, true);

        assertThat(catalog.namespaceExists(SESSION, "existing")).isTrue();
    }

    @Test
    public void testNestedListNamespacesPropagatesRecursiveRestFailures()
    {
        RESTSessionCatalog restSessionCatalog = new RESTSessionCatalog()
        {
            @Override
            public List<Namespace> listNamespaces(SessionContext context, Namespace namespace)
            {
                if (namespace.isEmpty()) {
                    return List.of(Namespace.of("failing"));
                }
                throw new RESTException("catalog failure");
            }
        };
        TrinoCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, true, false);

        assertThatThrownBy(() -> catalog.listNamespaces(SESSION))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Failed to list namespaces")
                .cause()
                .isInstanceOf(RESTException.class)
                .hasMessage("catalog failure");
    }

    private static class NamespaceDeletedDuringRecursiveListingCatalog
            extends RESTSessionCatalog
    {
        private static final Namespace EXISTING_NAMESPACE = Namespace.of("ExIsTiNg");
        private static final Namespace EXISTING_CHILD_NAMESPACE = Namespace.of("ExIsTiNg", "child");
        private static final Namespace DELETED_NAMESPACE = Namespace.of("deleted");

        @Override
        public List<Namespace> listNamespaces(SessionContext context, Namespace namespace)
        {
            if (namespace.isEmpty()) {
                return List.of(EXISTING_NAMESPACE, DELETED_NAMESPACE);
            }
            if (namespace.equals(EXISTING_NAMESPACE)) {
                return List.of(EXISTING_CHILD_NAMESPACE);
            }
            if (namespace.equals(EXISTING_CHILD_NAMESPACE)) {
                return List.of();
            }
            if (namespace.equals(DELETED_NAMESPACE)) {
                throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
            }
            throw new AssertionError("Unexpected namespace: " + namespace);
        }

        @Override
        public boolean namespaceExists(SessionContext context, Namespace namespace)
        {
            return namespace.equals(EXISTING_NAMESPACE);
        }
    }

    @Test
    void testRedirectTableToFallback()
            throws Exception
    {
        TrinoCatalog catalog = createTrinoCatalog(false);
        String namespace = "test_fallback_redirect_" + randomNameSuffix();
        String fallbackCatalogName = "iceberg_legacy";
        SchemaTableName table = new SchemaTableName(namespace, "a_table");
        SchemaTableName view = new SchemaTableName(namespace, "a_view");
        SchemaTableName missing = new SchemaTableName(namespace, "missing");
        try {
            catalog.createNamespace(SESSION, namespace, defaultNamespaceProperties(namespace), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
            catalog.newCreateTableTransaction(
                            SESSION,
                            table,
                            new Schema(Types.NestedField.optional(1, "col1", Types.LongType.get())),
                            PartitionSpec.unpartitioned(),
                            SortOrder.unsorted(),
                            Optional.of(arbitraryTableLocation(catalog, SESSION, table)),
                            ImmutableMap.of())
                    .commitTransaction();
            catalog.createView(
                    SESSION,
                    view,
                    new ConnectorViewDefinition(
                            "SELECT 1 id",
                            Optional.empty(),
                            Optional.empty(),
                            ImmutableList.of(new ConnectorViewDefinition.ViewColumn("id", INTEGER.getTypeId(), Optional.empty())),
                            Optional.empty(),
                            Optional.of(SESSION.getUser()),
                            false,
                            ImmutableList.of()),
                    false);

            // A table or view that exists in this catalog is not redirected.
            assertThat(catalog.redirectTableToFallback(SESSION, table, fallbackCatalogName)).isEmpty();
            assertThat(catalog.redirectTableToFallback(SESSION, view, fallbackCatalogName)).isEmpty();
            // A metadata table of an existing table is not redirected (existence is checked against the base table).
            assertThat(catalog.redirectTableToFallback(SESSION, new SchemaTableName(namespace, "a_table$partitions"), fallbackCatalogName)).isEmpty();

            // A missing relation is redirected to the fallback catalog, carrying the original (possibly suffixed) name.
            assertThat(catalog.redirectTableToFallback(SESSION, missing, fallbackCatalogName))
                    .contains(new CatalogSchemaTableName(fallbackCatalogName, missing));
            SchemaTableName missingPartitions = new SchemaTableName(namespace, "missing$partitions");
            assertThat(catalog.redirectTableToFallback(SESSION, missingPartitions, fallbackCatalogName))
                    .contains(new CatalogSchemaTableName(fallbackCatalogName, missingPartitions));
        }
        finally {
            catalog.dropView(SESSION, view);
            catalog.dropTable(SESSION, table);
            catalog.dropNamespace(SESSION, namespace);
        }
    }

    @Override
    protected TableInfo.ExtendedRelationType getViewType()
    {
        return OTHER_VIEW;
    }
}
