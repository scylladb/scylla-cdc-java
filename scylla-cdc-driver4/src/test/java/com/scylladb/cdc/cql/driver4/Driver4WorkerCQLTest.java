package com.scylladb.cdc.cql.driver4;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.metadata.Metadata;
import com.datastax.oss.driver.api.core.metadata.schema.KeyspaceMetadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.uuid.Uuids;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.google.common.collect.ImmutableMap;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.worker.ChangeId;
import com.scylladb.cdc.model.worker.ChangeTime;
import com.scylladb.cdc.model.worker.RawChange;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Driver4WorkerCQLTest {
    private static final int INT = ProtocolConstants.DataType.INT;
    private static final int VARCHAR = ProtocolConstants.DataType.VARCHAR;
    private static final int BLOB = ProtocolConstants.DataType.BLOB;
    private static final int TIMEUUID = ProtocolConstants.DataType.TIMEUUID;
    private static final byte[] STREAM_ID = new byte[16];
    private static final String KS_T_TWICE = "Tables ks.t and KS.T are configured, but both name the CDC log "
            + "table ks.t_scylla_cdc_log, so each change would be delivered twice. Configure the table once.";

    @Test
    public void testSameColumnsMatchesEqualPages() {
        ColumnDefinitions page = page("p", INT, "v", VARCHAR);
        assertTrue(Driver4WorkerCQL.sameColumns(page, page));
        // Without a result metadata ID, every page brings its own instance.
        assertTrue(Driver4WorkerCQL.sameColumns(page, page("p", INT, "v", VARCHAR)));
    }

    @Test
    public void testSameColumnsRejectsChangedPages() {
        ColumnDefinitions page = page("p", INT, "v", VARCHAR);
        assertFalse(Driver4WorkerCQL.sameColumns(page, page("p", INT, "v", INT)));
        assertFalse(Driver4WorkerCQL.sameColumns(page, page("p", INT, "w", VARCHAR)));
        assertFalse(Driver4WorkerCQL.sameColumns(page, page("p", INT)));
        assertFalse(Driver4WorkerCQL.sameColumns(page, null));
    }

    /**
     * Builds a page's columns as the driver does when a response carries its metadata.
     */
    private static ColumnDefinitions page(Object... namesAndTypes) {
        List<ColumnDefinition> columns = new ArrayList<>();
        for (int i = 0; i < namesAndTypes.length / 2; i++) {
            RawType type = RawType.PRIMITIVES.get((Integer) namesAndTypes[2 * i + 1]);
            ColumnSpec spec = new ColumnSpec("ks", "t_scylla_cdc_log", (String) namesAndTypes[2 * i], i, type);
            columns.add(new DefaultColumnDefinition(spec, AttachmentPoint.NONE));
        }
        return DefaultColumnDefinitions.valueOf(columns);
    }

    // Names resolve as validation does: unquoted letters, digits and underscores fold to lower case,
    // a quoted name is exact, and any other name is kept as-is.
    @Test
    public void testQueryResolvesNamesAsValidation() {
        assertQuery("SELECT * FROM ks.t_scylla_cdc_log WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "t");
        assertQuery("SELECT * FROM \"select\".order_scylla_cdc_log WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "select", "order");
        assertQuery("SELECT * FROM ks.tbl_scylla_cdc_log WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "Ks", "Tbl");
        assertQuery("SELECT * FROM \"Ks\".\"Tbl_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "\"Ks\"", "\"Tbl\"");
        assertQuery("SELECT * FROM ks.\"1events_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "1events");
        assertQuery("SELECT * FROM ks.\"with space_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "with space");
        assertQuery("SELECT * FROM ks.\"Q_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "\"Q\"");
    }

    private static void assertQuery(String expected, String keyspace, String table) {
        assertEquals(expected, Driver4WorkerCQL.getStmt(new TableName(keyspace, table)));
    }

    @Test
    public void testPrepareRejectsTwoSpellingsOfOneTable() {
        List<String> prepared = new ArrayList<>();
        Set<TableName> tables = new LinkedHashSet<>(
                Arrays.asList(new TableName("ks", "t"), new TableName("KS", "T")));

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> preparingWorker(prepared).prepare(tables));
        assertEquals(KS_T_TWICE, e.getMessage());
        assertEquals(Collections.emptyList(), prepared);
    }

    @Test
    public void testPrepareRejectsASecondSpellingOfAPreparedTable() throws Exception {
        List<String> prepared = new ArrayList<>();
        Driver4WorkerCQL worker = preparingWorker(prepared);
        worker.prepare(Collections.singleton(new TableName("ks", "t")));

        // Tablet mode prepares each table when its tasks are added.
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> worker.prepare(Collections.singleton(new TableName("KS", "T"))));
        assertEquals(KS_T_TWICE, e.getMessage());
        assertEquals(Collections.singletonList(Driver4WorkerCQL.getStmt(new TableName("ks", "t"))), prepared);
    }

    @Test
    public void testPrepareAcceptsDistinctTablesAndRepeatedNames() throws Exception {
        List<String> prepared = new ArrayList<>();
        Driver4WorkerCQL worker = preparingWorker(prepared);
        TableName quoted = new TableName("ks", "\"T\"");
        TableName unquoted = new TableName("ks", "t");

        worker.prepare(new LinkedHashSet<>(Arrays.asList(quoted, unquoted)));
        worker.prepare(Collections.singleton(unquoted));

        assertEquals(Arrays.asList(Driver4WorkerCQL.getStmt(quoted), Driver4WorkerCQL.getStmt(unquoted)),
                prepared);
    }

    @Test
    public void testReaderFailsWhenTheNextPageThrows() {
        RuntimeException failure = new IllegalStateException("unreadable row");
        AsyncResultSet firstPage = resultSet(0, null, resultSet(1, failure, null));

        assertFailsWith(failure, worker().new Driver4Reader(firstPage, Optional.empty()).nextChange());
    }

    @Test
    public void testMultiReaderFailsWhenALaterReaderThrows() {
        RuntimeException failure = new IllegalStateException("unreadable row");
        List<AsyncResultSet> resultSets = Arrays.asList(resultSet(0, null, null), resultSet(1, failure, null));

        assertFailsWith(failure, worker().new Driver4MultiReader(resultSets, Optional.empty()).nextChange());
    }

    @Test
    public void testReaderSkipsALongResumedPrefix() throws Exception {
        // With one stack frame per skipped row, this many rows overflow the default stack.
        int skipped = 100_000;
        UUID resumedTime = Uuids.startOf(1000);
        UUID laterTime = Uuids.startOf(2000);
        AsyncResultSet page = resultSet(skipped, cdcRow(resumedTime), cdcRow(laterTime), null);

        Driver4WorkerCQL.Driver4Reader reader = worker().new Driver4Reader(page, Optional.of(changeId(resumedTime)));

        Optional<RawChange> change = reader.nextChange().get(5, TimeUnit.SECONDS);
        assertEquals(laterTime, change.get().getId().getChangeTime().getUUID());
        assertEquals(Optional.empty(), reader.nextChange().get(5, TimeUnit.SECONDS));
    }

    @Test
    public void testReaderFetchesTheNextPageAfterSkippedRows() throws Exception {
        UUID resumedTime = Uuids.startOf(1000);
        UUID laterTime = Uuids.startOf(2000);
        UUID latestTime = Uuids.startOf(3000);
        CompletableFuture<AsyncResultSet> nextPage = new CompletableFuture<>();
        AsyncResultSet page = resultSet(3, cdcRow(resumedTime), null, nextPage);

        Driver4WorkerCQL.Driver4Reader reader = worker().new Driver4Reader(page, Optional.of(changeId(resumedTime)));

        CompletableFuture<Optional<RawChange>> change = reader.nextChange();
        assertFalse(change.isDone());
        nextPage.complete(resultSet(1, cdcRow(laterTime), cdcRow(latestTime), null));
        assertEquals(laterTime, change.get(5, TimeUnit.SECONDS).get().getId().getChangeTime().getUUID());
        assertEquals(latestTime, reader.nextChange().get(5, TimeUnit.SECONDS).get().getId().getChangeTime().getUUID());
        assertEquals(Optional.empty(), reader.nextChange().get(5, TimeUnit.SECONDS));
    }

    private static ChangeId changeId(UUID time) {
        return new ChangeId(new StreamId(ByteBuffer.wrap(STREAM_ID)), new ChangeTime(time));
    }

    /**
     * Returns a CDC log row of {@code ks.t} with only the stream ID and the time.
     */
    private static Row cdcRow(UUID time) {
        return new DefaultRow(page("cdc$stream_id", BLOB, "cdc$time", TIMEUUID), Arrays.asList(
                TypeCodecs.BLOB.encode(ByteBuffer.wrap(STREAM_ID), ProtocolVersion.DEFAULT),
                TypeCodecs.TIMEUUID.encode(time, ProtocolVersion.DEFAULT)), AttachmentPoint.NONE);
    }

    private static void assertFailsWith(Throwable expected, CompletableFuture<Optional<RawChange>> change) {
        // Bounded: before the fix, the future never completed.
        ExecutionException e = assertThrows(ExecutionException.class, () -> change.get(5, TimeUnit.SECONDS));
        assertSame(expected, e.getCause());
    }

    /**
     * Returns a worker whose session answers every keyspace and table lookup with a table without
     * columns, and fails on any other call.
     */
    private static Driver4WorkerCQL worker() {
        TableMetadata table = fake(TableMetadata.class, ImmutableMap.of("getPartitionKey", Collections.emptyList(),
                "getClusteringColumns", Collections.emptyMap(), "getColumns", Collections.emptyMap()));
        KeyspaceMetadata keyspace = fake(KeyspaceMetadata.class, ImmutableMap.of("getTable", Optional.of(table)));
        Metadata metadata = fake(Metadata.class, ImmutableMap.of("getKeyspace", Optional.of(keyspace)));
        return new Driver4WorkerCQL(fake(CqlSession.class, ImmutableMap.of("getMetadata", metadata)),
                DefaultConsistencyLevel.ONE);
    }

    /** Returns a worker whose session prepares any query, adding it to {@code prepared}, and fails otherwise. */
    private static Driver4WorkerCQL preparingWorker(List<String> prepared) {
        CqlSession session = (CqlSession) Proxy.newProxyInstance(CqlSession.class.getClassLoader(),
                new Class<?>[] {CqlSession.class}, (proxy, method, args) -> {
                    if (!method.getName().equals("prepareAsync") || !(args[0] instanceof String)) {
                        throw new UnsupportedOperationException(method.getName());
                    }
                    prepared.add((String) args[0]);
                    PreparedStatement statement = fake(PreparedStatement.class, Collections.emptyMap());
                    return CompletableFuture.completedFuture(statement);
                });
        return new Driver4WorkerCQL(session, DefaultConsistencyLevel.ONE);
    }

    /**
     * Returns a fake that answers each method in {@code answers} by name, whatever the arguments.
     */
    @SuppressWarnings("unchecked")
    private static <T> T fake(Class<T> type, Map<String, Object> answers) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            if (!answers.containsKey(method.getName())) {
                throw new UnsupportedOperationException(method.getName());
            }
            return answers.get(method.getName());
        });
    }

    /**
     * Returns a page of {@code remaining} rows whose reading throws {@code failure}, followed by
     * {@code next} unless it is null.
     */
    private static AsyncResultSet resultSet(int remaining, RuntimeException failure, AsyncResultSet next) {
        return (AsyncResultSet) Proxy.newProxyInstance(AsyncResultSet.class.getClassLoader(),
                new Class<?>[] {AsyncResultSet.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "remaining":
                            return remaining;
                        case "one":
                            throw failure;
                        case "hasMorePages":
                            return next != null;
                        case "fetchNextPage":
                            return CompletableFuture.completedFuture(next);
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }

    /**
     * Returns a page of {@code repeats} times {@code repeated}, then {@code last} unless it is null,
     * followed by the page {@code next} completes with, unless it is null.
     */
    private static AsyncResultSet resultSet(int repeats, Row repeated, Row last, CompletableFuture<AsyncResultSet> next) {
        int size = last == null ? repeats : repeats + 1;
        AtomicInteger read = new AtomicInteger();
        return (AsyncResultSet) Proxy.newProxyInstance(AsyncResultSet.class.getClassLoader(),
                new Class<?>[] {AsyncResultSet.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "remaining":
                            return size - read.get();
                        case "one":
                            return read.getAndIncrement() < repeats ? repeated : last;
                        case "hasMorePages":
                            return next != null;
                        case "fetchNextPage":
                            return next;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }
}
