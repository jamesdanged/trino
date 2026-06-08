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
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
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
    private static final SchemaTableName LOCAL_TABLE = new SchemaTableName("schema", "present");
    private static final SchemaTableName MIGRATED_TABLE = new SchemaTableName("schema", "migrated");
    private static final String FALLBACK_CATALOG = "iceberg_polaris";

    @Test
    void testRedirectsWhenTableNotFoundLocally()
    {
        ConnectorMetadata metadata = metadataOver(LOCAL_TABLE);
        assertThat(metadata.redirectTable(sessionWithFallback(), MIGRATED_TABLE))
                .contains(new CatalogSchemaTableName(FALLBACK_CATALOG, MIGRATED_TABLE));
    }

    @Test
    void testNoRedirectWhenTablePresentLocally()
    {
        ConnectorMetadata metadata = metadataOver(LOCAL_TABLE);
        assertThat(metadata.redirectTable(sessionWithFallback(), LOCAL_TABLE))
                .isEmpty();
    }

    @Test
    void testNoRedirectWhenFallbackNotConfigured()
    {
        ConnectorMetadata metadata = metadataOver(LOCAL_TABLE);
        assertThat(metadata.redirectTable(sessionWithoutFallback(), MIGRATED_TABLE))
                .isEmpty();
    }

    @Test
    void testRedirectsMetadataTableOfMigratedTable()
    {
        // Querying "migrated$partitions" must redirect carrying the original suffixed name,
        // because existence is checked against the base data table "migrated".
        ConnectorMetadata metadata = metadataOver(LOCAL_TABLE);
        SchemaTableName partitions = new SchemaTableName("schema", "migrated$partitions");
        assertThat(metadata.redirectTable(sessionWithFallback(), partitions))
                .contains(new CatalogSchemaTableName(FALLBACK_CATALOG, partitions));
    }

    @Test
    void testNoRedirectForMetadataTableOfLocalTable()
    {
        // Regression guard for suffix handling: "present$partitions" of a LOCAL table must NOT redirect.
        ConnectorMetadata metadata = metadataOver(LOCAL_TABLE);
        SchemaTableName partitions = new SchemaTableName("schema", "present$partitions");
        assertThat(metadata.redirectTable(sessionWithFallback(), partitions))
                .isEmpty();
    }

    private static ConnectorMetadata metadataOver(SchemaTableName... presentTables)
    {
        return new IcebergMetadata(
                PLANNER_CONTEXT.getTypeManager(),
                jsonCodec(CommitTaskData.class),
                new FakeTrinoCatalog(ImmutableSet.copyOf(presentTables)),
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

    private static ConnectorSession sessionWithFallback()
    {
        return session(ImmutableMap.of("fallback_catalog_name", FALLBACK_CATALOG));
    }

    private static ConnectorSession sessionWithoutFallback()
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
     * Hand-written fake (the project bans mocking libraries). Only {@link #loadTable} is relevant to
     * {@code redirectTable}: it throws {@link TableNotFoundException} unless the base table is present.
     * The returned value is unused by {@code redirectTable}, so present tables resolve to {@code null}.
     */
    private static final class FakeTrinoCatalog
            implements TrinoCatalog
    {
        private final Set<SchemaTableName> presentTables;

        private FakeTrinoCatalog(Set<SchemaTableName> presentTables)
        {
            this.presentTables = ImmutableSet.copyOf(presentTables);
        }

        @Override
        public BaseTable loadTable(ConnectorSession session, SchemaTableName schemaTableName)
        {
            if (!presentTables.contains(schemaTableName)) {
                throw new TableNotFoundException(schemaTableName);
            }
            return null;
        }

        @Override
        public Optional<CatalogSchemaTableName> redirectTable(ConnectorSession session, SchemaTableName tableName, String hiveCatalogName)
        {
            return Optional.empty();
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
