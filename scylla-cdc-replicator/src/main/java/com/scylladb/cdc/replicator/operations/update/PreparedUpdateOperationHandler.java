package com.scylladb.cdc.replicator.operations.update;

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ColumnMetadata;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.RegularStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TableMetadata;
import com.datastax.driver.core.querybuilder.QueryBuilder;
import com.datastax.driver.core.querybuilder.Update;
import com.scylladb.cdc.model.worker.RawChange;
import com.scylladb.cdc.replicator.driver3.Driver3FromLibraryTranslator;
import com.scylladb.cdc.replicator.operations.ExecutingPreparedStatementHandler;

import java.util.HashSet;
import java.util.Set;

import static com.datastax.driver.core.querybuilder.QueryBuilder.*;

public class PreparedUpdateOperationHandler extends ExecutingPreparedStatementHandler {
    // Prepared only for tables with static columns, null otherwise.
    private final PreparedStatement staticStmt;

    protected RegularStatement getStatement(TableMetadata tableMetadata) {
        // Build an UPDATE prepared statement:
        //
        // UPDATE table
        // USING TIMESTAMP ? AND TTL ?
        // SET v1 = ? AND v2 = ? AND v3 = ? ...
        // WHERE pk1 = ? AND pk2 = ? ... AND ck1 = ? AND ck2 = ? ...

        Update builder = QueryBuilder.update(tableMetadata);
        Set<ColumnMetadata> primaryColumns = new HashSet<>(tableMetadata.getPrimaryKey());
        tableMetadata.getColumns().forEach(column -> {
            if (primaryColumns.contains(column)) {
                // SET v_i = ?
                builder.where(eq(column.getName(), bindMarker(column.getName())));
            } else {
                // WHERE pk_i = ?
                // WHERE ck_i = ?
                builder.with(set(column.getName(), bindMarker(column.getName())));
            }
        });

        builder.using(timestamp(bindMarker(TIMESTAMP_MARKER_NAME))).and(ttl(bindMarker(TTL_MARKER_NAME)));
        return builder;
    }

    private static RegularStatement getStaticStatement(TableMetadata tableMetadata) {
        // A CDC row for a static row update has null clustering key
        // columns, so build an UPDATE of the static columns that is
        // restricted by the partition key only:
        //
        // UPDATE table
        // USING TIMESTAMP ? AND TTL ?
        // SET s1 = ? AND s2 = ? ...
        // WHERE pk1 = ? AND pk2 = ? ...

        Update builder = QueryBuilder.update(tableMetadata);
        tableMetadata.getPartitionKey().forEach(column ->
                builder.where(eq(column.getName(), bindMarker(column.getName()))));
        tableMetadata.getColumns().stream().filter(ColumnMetadata::isStatic).forEach(column ->
                builder.with(set(column.getName(), bindMarker(column.getName()))));

        builder.using(timestamp(bindMarker(TIMESTAMP_MARKER_NAME))).and(ttl(bindMarker(TTL_MARKER_NAME)));
        return builder;
    }

    @Override
    protected PreparedStatement getPreparedStatement(RawChange change) {
        if (staticStmt != null && isStaticRow(change)) {
            return staticStmt;
        }
        return super.getPreparedStatement(change);
    }

    private boolean isStaticRow(RawChange change) {
        // A clustering key column is never null in a change to a clustering
        // row; Scylla leaves all of them null in the CDC row for a static row.
        for (ColumnMetadata column : table.getClusteringColumns()) {
            if (change.getAsObject(column.getName()) != null) {
                return false;
            }
        }
        return true;
    }

    @Override
    protected void bindInternal(BoundStatement statement, RawChange change) {
        // We prepared an UPDATE statement with all columns, so
        // we can easily bind all values from change.
        //
        // If the change does not specify all column values,
        // the bound statement will have those values
        // unset - not modifying already present cells
        // in the destination table (protocol v4 guarantee).
        bindAllNonCDCColumns(statement, change);

        if (staticStmt != null && statement.preparedStatement() != staticStmt) {
            // Static columns are written by the CDC row for the static row.
            // The row for a clustering row (including its post-image) leaves
            // them null, which must not overwrite the static values.
            for (ColumnMetadata column : table.getColumns()) {
                if (column.isStatic()) {
                    statement.unset(column.getName());
                }
            }
        }

        bindTTL(statement, change);

        // The TIMESTAMP value is set by ExecutingPreparedStatementHandler.
    }

    public PreparedUpdateOperationHandler(Session session, Driver3FromLibraryTranslator driver3FromLibraryTranslator,
                                          TableMetadata tableMetadata) {
        super(session, driver3FromLibraryTranslator, tableMetadata);

        boolean hasStaticColumns = tableMetadata.getColumns().stream().anyMatch(ColumnMetadata::isStatic);
        staticStmt = hasStaticColumns ? session.prepare(getStaticStatement(tableMetadata)) : null;
    }
}
