package com.scylladb.cdc.replicator.operations.delete;

import com.datastax.driver.core.ColumnMetadata;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.TableMetadata;
import com.datastax.driver.core.querybuilder.Delete;
import com.datastax.driver.core.querybuilder.QueryBuilder;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.worker.RawChange;
import com.scylladb.cdc.model.worker.cql.Cell;
import com.scylladb.cdc.replicator.driver3.Driver3FromLibraryTranslator;
import com.scylladb.cdc.replicator.operations.ExecutingStatementHandler;

import java.util.ArrayList;
import java.util.List;

import static com.datastax.driver.core.querybuilder.QueryBuilder.*;

public class RangeDeleteEndOperationHandler extends ExecutingStatementHandler {
    private final TableMetadata tableMetadata;
    private final RangeDeleteState state;
    private final Driver3FromLibraryTranslator driver3FromLibraryTranslator;
    private final boolean isEndInclusive;

    @Override
    public Statement getStatement(RawChange change, ConsistencyLevel consistencyLevel) {
        // Build a DELETE statement:
        //
        // DELETE FROM table
        // USING TIMESTAMP ?
        // WHERE pk1 = ? AND pk2 = ? ... [AND (ck1, ...) [> | >=] (?, ...)] [AND (ck1, ...) [< | <=] (?, ...)]

        StreamId streamId = change.getId().getStreamId();

        // Find a matching row range delete start, which
        // was added by RangeDeleteStartOperationHandler.
        RangeDeleteState.DeletionStart start = state.consumeStart(streamId);
        if (start == null) {
            throw new IllegalStateException("Got range deletion end but no start in stream " + streamId);
        }

        Delete builder = QueryBuilder.delete().from(tableMetadata);

        for (ColumnMetadata column : tableMetadata.getPartitionKey()) {
            builder.where(eq(column.getName(), driver3FromLibraryTranslator.translate(
                    start.change.getCell(column.getName()))));
        }

        // A CDC bound contains a non-null clustering prefix. Preserve the whole
        // prefix: comparing only its last component loses lexicographic ordering.
        addBound(builder, start.change, true, start.isInclusive);
        addBound(builder, change, false, isEndInclusive);

        // USING TIMESTAMP ?
        builder.using(timestamp(change.getId().getChangeTime().getTimestamp()));

        builder.setConsistencyLevel(consistencyLevel);
        builder.setIdempotent(true);
        return builder;
    }

    private void addBound(Delete builder, RawChange change, boolean isStart, boolean inclusive) {
        List<String> columns = new ArrayList<>();
        List<Object> values = new ArrayList<>();
        for (ColumnMetadata column : tableMetadata.getClusteringColumns()) {
            Cell cell = change.getCell(column.getName());
            if (cell.getAsObject() == null) {
                break;
            }
            columns.add(column.getName());
            values.add(driver3FromLibraryTranslator.translate(cell));
        }
        // An empty prefix represents an unbounded end of the partition.
        if (columns.isEmpty()) {
            return;
        }
        if (isStart) {
            builder.where(inclusive ? gte(columns, values) : gt(columns, values));
        } else {
            builder.where(inclusive ? lte(columns, values) : lt(columns, values));
        }
    }

    public RangeDeleteEndOperationHandler(Session session, TableMetadata tableMetadata, Driver3FromLibraryTranslator driver3FromLibraryTranslator,
                                          RangeDeleteState state, boolean isEndInclusive) {
        super(session);
        this.tableMetadata = tableMetadata;
        this.state = state;
        this.driver3FromLibraryTranslator = driver3FromLibraryTranslator;
        this.isEndInclusive = isEndInclusive;
    }
}
