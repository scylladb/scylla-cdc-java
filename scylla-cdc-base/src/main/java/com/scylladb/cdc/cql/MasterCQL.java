package com.scylladb.cdc.cql;

import java.util.Optional;
import java.util.SortedSet;
import java.util.concurrent.CompletableFuture;

import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.master.GenerationMetadata;

public interface MasterCQL {

    CompletableFuture<Optional<Long>> fetchTableTTL(TableName tableName);
    CompletableFuture<Optional<Throwable>> validateTable(TableName table);
    Boolean usesTablets(TableName tableName);

    // Vnode-based CDC methods
    CompletableFuture<Optional<GenerationId>> fetchFirstGenerationId();
    CompletableFuture<GenerationMetadata> fetchGenerationMetadata(GenerationId id);
    CompletableFuture<Optional<Timestamp>> fetchGenerationEnd(GenerationId id);

    // Tablet-based CDC methods
    CompletableFuture<GenerationId> fetchFirstTableGenerationId(TableName table);
    CompletableFuture<GenerationMetadata> fetchTableGenerationMetadata(TableName table, GenerationId generationId);
    CompletableFuture<Optional<Timestamp>> fetchTableGenerationEnd(TableName table, GenerationId generationId);

    /**
     * Returns whether {@link #fetchTableGenerationTimestamps(TableName)} is implemented. Without
     * it, the master cannot follow a table across a vnodes-to-tablets migration of its keyspace
     * and uses one metadata model for all tables. The default is {@code false}.
     *
     * @return whether the table timestamps can be fetched
     */
    default boolean supportsTableGenerationTimestamps() {
        return false;
    }

    /**
     * Fetches every timestamp listed for the table in {@code system.cdc_timestamps}, in ascending
     * order and including the unix epoch, which {@link #fetchFirstTableGenerationId(TableName)}
     * skips. A table of a keyspace migrated from vnodes to tablets is listed from the end of the
     * migration with the epoch first: its changes older than the next timestamp are in the vnode
     * generations. The result is empty while the table is not listed, as for a table of a vnodes
     * keyspace. The future fails if the query fails, for example on a server without the table.
     * The table is node-local, so implementations read all timestamps with one query, which
     * makes the result the view of one node. The default fails with
     * {@link UnsupportedOperationException}.
     *
     * @param table the CDC-enabled table
     * @return the table's timestamps in ascending order
     */
    default CompletableFuture<SortedSet<Timestamp>> fetchTableGenerationTimestamps(TableName table) {
        CompletableFuture<SortedSet<Timestamp>> result = new CompletableFuture<>();
        result.completeExceptionally(new UnsupportedOperationException(
                "Fetching the timestamps of a table is not supported by " + getClass().getName()));
        return result;
    }
}
