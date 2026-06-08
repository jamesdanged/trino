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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.spi.NodeVersion;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableSchema;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.MetadataProvider;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.testing.TestingConnectorSession;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.Transaction;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.Duration.ZERO;
import static io.trino.plugin.iceberg.IcebergTestUtils.TABLE_STATISTICS_READER;
import static io.trino.plugin.iceberg.delete.DeletionVectorWriter.UNSUPPORTED_DELETION_VECTOR_WRITER;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergMetadataRedirectTable
{
    private static final String PREFERRED_CATALOG = "iceberg_polaris";
    private static final SchemaTableName TABLE = new SchemaTableName("schema", "orders");
    private static final CatalogSchemaTableName PREFERRED_TABLE = new CatalogSchemaTableName(PREFERRED_CATALOG, TABLE);

    @Test
    void testRedirectsWhenTableExistsInPreferredCatalog()
    {
        // The preferred catalog has the table, so it is preferred regardless of whether this catalog has it.
        ConnectorMetadata metadata = metadata(existsInPreferred(TABLE));
        assertThat(metadata.redirectTable(sessionWithPreferred(), TABLE))
                .contains(PREFERRED_TABLE);
    }

    @Test
    void testNoRedirectWhenTableAbsentFromPreferredCatalog()
    {
        // The preferred catalog does not have the table, so this catalog is used.
        ConnectorMetadata metadata = metadata(existsInPreferred(/* nothing */));
        assertThat(metadata.redirectTable(sessionWithPreferred(), TABLE))
                .isEmpty();
    }

    @Test
    void testNoRedirectWhenPreferredCatalogNotConfigured()
    {
        ConnectorMetadata metadata = metadata(existsInPreferred(TABLE));
        assertThat(metadata.redirectTable(sessionWithoutPreferred(), TABLE))
                .isEmpty();
    }

    @Test
    void testRedirectsMetadataTableWhenBaseTableExistsInPreferredCatalog()
    {
        // Existence is checked against the base table "orders"; the redirect carries the original suffixed name.
        ConnectorMetadata metadata = metadata(existsInPreferred(TABLE));
        SchemaTableName partitions = new SchemaTableName("schema", "orders$partitions");
        assertThat(metadata.redirectTable(sessionWithPreferred(), partitions))
                .contains(new CatalogSchemaTableName(PREFERRED_CATALOG, partitions));
    }

    @Test
    void testNoRedirectForMetadataTableWhenBaseTableAbsentFromPreferredCatalog()
    {
        // Regression guard for suffix handling: "orders$partitions" must not redirect when "orders" is absent there.
        ConnectorMetadata metadata = metadata(existsInPreferred(/* nothing */));
        SchemaTableName partitions = new SchemaTableName("schema", "orders$partitions");
        assertThat(metadata.redirectTable(sessionWithPreferred(), partitions))
                .isEmpty();
    }

    @Test
    void testHiveRedirectTakesPrecedence()
    {
        // When a Hive (non-Iceberg) redirect applies, it wins and the preferred catalog is never consulted.
        CatalogSchemaTableName hiveTarget = new CatalogSchemaTableName("hive", TABLE);
        FakeTrinoCatalog catalog = new FakeTrinoCatalog(Optional.of(hiveTarget));
        ConnectorMetadata metadata = metadata(catalog, failingMetadataProvider());
        assertThat(metadata.redirectTable(sessionWithHiveAndPreferred(), TABLE))
                .contains(hiveTarget);
    }

    private static ConnectorMetadata metadata(MetadataProvider metadataProvider)
    {
        return metadata(new FakeTrinoCatalog(Optional.empty()), metadataProvider);
    }

    private static ConnectorMetadata metadata(TrinoCatalog catalog, MetadataProvider metadataProvider)
    {
        return new IcebergMetadata(
                PLANNER_CONTEXT.getTypeManager(),
                jsonCodec(CommitTaskData.class),
                catalog,
                metadataProvider,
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
    }

    private static MetadataProvider existsInPreferred(SchemaTableName... tables)
    {
        ImmutableSet.Builder<CatalogSchemaTableName> present = ImmutableSet.builder();
        for (SchemaTableName table : tables) {
            present.add(new CatalogSchemaTableName(PREFERRED_CATALOG, table));
        }
        Set<CatalogSchemaTableName> presentTables = present.build();
        return (_, tableName) -> presentTables.contains(tableName)
                ? Optional.of(new ConnectorTableSchema(tableName.getSchemaTableName(), ImmutableList.of(), ImmutableList.of()))
                : Optional.empty();
    }

    private static MetadataProvider failingMetadataProvider()
    {
        return (_, _) -> {
            throw new AssertionError("preferred catalog must not be consulted when the Hive redirect applies");
        };
    }

    private static ConnectorSession sessionWithPreferred()
    {
        return session(ImmutableMap.of("preferred_catalog_name", PREFERRED_CATALOG));
    }

    private static ConnectorSession sessionWithHiveAndPreferred()
    {
        return session(ImmutableMap.of("hive_catalog_name", "hive", "preferred_catalog_name", PREFERRED_CATALOG));
    }

    private static ConnectorSession sessionWithoutPreferred()
    {
        return session(ImmutableMap.of());
    }

    private static ConnectorSession session(Map<String, Object> propertyValues)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig(),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig())
                        .getSessionProperties())
                .setPropertyValues(propertyValues)
                .build();
    }

    /**
     * Hand-written fake (the project bans mocking libraries). Only {@link #redirectTable} is relevant to the metadata
     * under test: it returns the configured Hive redirect. No other method is exercised by {@code redirectTable}.
     */
    private static final class FakeTrinoCatalog
            implements TrinoCatalog
    {
        private final Optional<CatalogSchemaTableName> hiveRedirect;

        private FakeTrinoCatalog(Optional<CatalogSchemaTableName> hiveRedirect)
        {
            this.hiveRedirect = hiveRedirect;
        }

        @Override
        public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName, String hiveCatalogName)
        {
            return hiveRedirect;
        }

        @Override
        public BaseTable loadTable(ConnectorSession session, SchemaTableName schemaTableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean namespaceExists(ConnectorSession session, String namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listNamespaces(ConnectorSession session)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropNamespace(ConnectorSession session, String namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Object> loadNamespaceMetadata(ConnectorSession session, String namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<TrinoPrincipal> getNamespacePrincipal(ConnectorSession session, String namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createNamespace(ConnectorSession session, String namespace, Map<String, Object> properties, TrinoPrincipal owner)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setNamespacePrincipal(ConnectorSession session, String namespace, TrinoPrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameNamespace(ConnectorSession session, String source, String target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<TableInfo> listTables(ConnectorSession session, Optional<String> namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<SchemaTableName> listIcebergTables(ConnectorSession session, Optional<String> namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Iterator<RelationColumnsMetadata>> streamRelationColumns(
                ConnectorSession session,
                Optional<String> namespace,
                UnaryOperator<Set<SchemaTableName>> relationFilter,
                Predicate<SchemaTableName> isRedirected)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Iterator<RelationCommentMetadata>> streamRelationComments(
                ConnectorSession session,
                Optional<String> namespace,
                UnaryOperator<Set<SchemaTableName>> relationFilter,
                Predicate<SchemaTableName> isRedirected)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Transaction newCreateTableTransaction(
                ConnectorSession session,
                SchemaTableName schemaTableName,
                Schema schema,
                PartitionSpec partitionSpec,
                SortOrder sortOrder,
                Optional<String> location,
                Map<String, String> properties)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Transaction newCreateOrReplaceTableTransaction(
                ConnectorSession session,
                SchemaTableName schemaTableName,
                Schema schema,
                PartitionSpec partitionSpec,
                SortOrder sortOrder,
                String location,
                Map<String, String> properties)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void registerTable(ConnectorSession session, SchemaTableName tableName, TableMetadata tableMetadata)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void unregisterTable(ConnectorSession session, SchemaTableName tableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropTable(ConnectorSession session, SchemaTableName schemaTableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropCorruptedTable(ConnectorSession session, SchemaTableName schemaTableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameTable(ConnectorSession session, SchemaTableName from, SchemaTableName to)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<SchemaTableName, List<ColumnMetadata>> tryGetColumnMetadata(ConnectorSession session, List<SchemaTableName> tables)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateTableComment(ConnectorSession session, SchemaTableName schemaTableName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateViewComment(ConnectorSession session, SchemaTableName schemaViewName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateViewColumnComment(ConnectorSession session, SchemaTableName schemaViewName, String columnName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String defaultTableLocation(ConnectorSession session, SchemaTableName schemaTableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setTablePrincipal(ConnectorSession session, SchemaTableName schemaTableName, TrinoPrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createView(ConnectorSession session, SchemaTableName schemaViewName, ConnectorViewDefinition definition, boolean replace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setViewPrincipal(ConnectorSession session, SchemaTableName schemaViewName, TrinoPrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropView(ConnectorSession session, SchemaTableName schemaViewName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> namespace)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createMaterializedView(
                ConnectorSession session,
                SchemaTableName viewName,
                ConnectorMaterializedViewDefinition definition,
                Map<String, Object> materializedViewProperties,
                boolean replace,
                boolean ignoreExisting)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateMaterializedViewColumnComment(ConnectorSession session, SchemaTableName schemaViewName, String columnName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropMaterializedView(ConnectorSession session, SchemaTableName viewName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<ConnectorMaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Object> getMaterializedViewProperties(ConnectorSession session, SchemaTableName viewName, ConnectorMaterializedViewDefinition definition)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<BaseTable> getMaterializedViewStorageTable(ConnectorSession session, SchemaTableName viewName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameMaterializedView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateColumnComment(ConnectorSession session, SchemaTableName schemaTableName, ColumnIdentity columnIdentity, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }
    }
}
