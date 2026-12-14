package com.scylladb.cdc.cql.driver3;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.KeyspaceMetadata;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.TableMetadata;
import com.datastax.driver.core.utils.UUIDs;
import com.google.common.util.concurrent.SettableFuture;
import com.scylladb.cdc.cql.WorkerCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.worker.ChangeId;
import com.scylladb.cdc.model.worker.ChangeTime;
import com.scylladb.cdc.model.worker.RawChange;
import com.scylladb.cdc.model.worker.Task;
import com.scylladb.cdc.model.worker.TaskState;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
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
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class Driver3WorkerCQLReaderTest {
    private static final byte[] STREAM_ID = new byte[16];
    private final RuntimeException failure = new IllegalArgumentException("Invalid row schema");
    private final Metadata metadata = mock(Metadata.class);
    private final Driver3WorkerCQL worker = worker(metadata);

    @Test
    void initialRowFailureCompletesFuture() {
        assertFailure(worker.new Driver3Reader(failingRows(), Optional.empty()).nextChange());
    }

    @Test
    void laterStreamRowFailureCompletesFuture() {
        ResultSet empty = mock(ResultSet.class);
        when(empty.isFullyFetched()).thenReturn(true);
        assertFailure(worker.new Driver3MultiReader(List.of(empty, failingRows()), Optional.empty()).nextChange());
    }

    @Test
    void fetchedPageRowFailureCompletesFuture() {
        SettableFuture<ResultSet> page = SettableFuture.create();
        ResultSet initial = mock(ResultSet.class);
        when(initial.fetchMoreResults()).thenReturn(page);
        CompletableFuture<?> result = worker.new Driver3Reader(initial, Optional.empty()).nextChange();
        assertFalse(result.isDone());

        page.set(failingRows());

        assertFailure(result);
    }

    @Test
    void fetchFailureCompletesFuture() {
        SettableFuture<ResultSet> page = SettableFuture.create();
        ResultSet initial = mock(ResultSet.class);
        when(initial.fetchMoreResults()).thenReturn(page);
        CompletableFuture<?> result = worker.new Driver3Reader(initial, Optional.empty()).nextChange();
        page.setException(failure);
        assertFailure(result);
    }

    @Test
    void fetchedPageSchemaFailureCompletesFuture() {
        when(metadata.getKeyspace(Metadata.quote("ks"))).thenThrow(failure);
        SettableFuture<ResultSet> page = SettableFuture.create();
        ResultSet initial = mock(ResultSet.class);
        when(initial.fetchMoreResults()).thenReturn(page);
        CompletableFuture<?> result = worker.new Driver3Reader(initial, Optional.empty()).nextChange();
        assertFalse(result.isDone());

        page.set(schemaRows());

        assertFailure(result);
    }

    @Test
    void laterStreamSchemaInconsistencyCompletesFuture() {
        ResultSet empty = mock(ResultSet.class);
        when(empty.isFullyFetched()).thenReturn(true);
        CompletableFuture<?> result = worker.new Driver3MultiReader(
                List.of(empty, schemaRows()), Optional.empty()).nextChange();

        ExecutionException thrown = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertTrue(thrown.getCause() instanceof Driver3SchemaFactory.UnresolvableSchemaInconsistencyException);
        assertEquals("Keyspace 'ks' is missing from the cluster metadata.", thrown.getCause().getMessage());
    }

    @Test
    void tabletQueryRowFailureCompletesFuture() throws Exception {
        SettableFuture<ResultSet> query = SettableFuture.create();
        CompletableFuture<WorkerCQL.Reader> result = worker.wrapResults(tabletTask(),
                List.of(mock(ResultSetFuture.class, delegatesTo(query))));
        assertFalse(result.isDone());

        query.set(failingRows());

        WorkerCQL.Reader reader = result.get(5, TimeUnit.SECONDS);
        assertEquals(Driver3WorkerCQL.Driver3Reader.class, reader.getClass());
        assertFailure(reader.nextChange());
    }

    @Test
    void executedQueryThenLaterStreamFailureCompletesFuture() throws Exception {
        SettableFuture<ResultSet> query = SettableFuture.create();
        ResultSet empty = mock(ResultSet.class);
        when(empty.isFullyFetched()).thenReturn(true);
        SettableFuture<ResultSet> first = SettableFuture.create();
        first.set(empty);
        CompletableFuture<WorkerCQL.Reader> reader = worker.wrapResults(task(), List.of(
                mock(ResultSetFuture.class, delegatesTo(first)), mock(ResultSetFuture.class, delegatesTo(query))));
        assertFalse(reader.isDone());

        query.set(failingRows());

        assertFailure(reader.get(5, TimeUnit.SECONDS).nextChange());
    }

    @Test
    void queryFailureCompletesReaderFuture() {
        SettableFuture<ResultSet> query = SettableFuture.create();
        CompletableFuture<?> reader = worker.wrapResults(task(),
                List.of(mock(ResultSetFuture.class, delegatesTo(query))));
        query.setException(failure);
        assertFailure(reader);
    }

    @Test
    void longResumedPrefixIsSkippedWithoutRecursion() throws Exception {
        knowBaseTable();
        // With stack frames per skipped row, this many rows overflow the default stack.
        int skipped = 100_000;
        UUID resumedTime = UUIDs.startOf(1000);
        UUID laterTime = UUIDs.startOf(2000);
        UUID latestTime = UUIDs.startOf(3000);
        ResultSet page = resultSet(skipped, cdcRow(resumedTime), cdcRow(laterTime), cdcRow(latestTime));

        Driver3WorkerCQL.Driver3Reader reader = worker.new Driver3Reader(page, Optional.of(changeId(resumedTime)));

        assertEquals(laterTime, changeTime(reader.nextChange()));
        assertEquals(latestTime, changeTime(reader.nextChange()));
        assertEquals(Optional.empty(), reader.nextChange().get(5, TimeUnit.SECONDS));
    }

    @Test
    void skippedPageThenFetchesNextPageAsynchronously() throws Exception {
        knowBaseTable();
        UUID resumedTime = UUIDs.startOf(1000);
        UUID laterTime = UUIDs.startOf(2000);
        SettableFuture<ResultSet> nextPage = SettableFuture.create();
        ResultSet page = resultSet(3, cdcRow(resumedTime));
        when(page.isFullyFetched()).thenReturn(false);
        when(page.fetchMoreResults()).thenReturn(nextPage);

        CompletableFuture<Optional<RawChange>> change =
                worker.new Driver3Reader(page, Optional.of(changeId(resumedTime))).nextChange();
        assertFalse(change.isDone());

        nextPage.set(resultSet(0, null, cdcRow(laterTime)));

        assertEquals(laterTime, changeTime(change));
    }

    private ResultSet failingRows() {
        Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenThrow(failure);
        ResultSet rows = mock(ResultSet.class);
        when(rows.getAvailableWithoutFetching()).thenReturn(1);
        when(rows.one()).thenReturn(row);
        return rows;
    }

    private ResultSet schemaRows() {
        ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.getKeyspace(0)).thenReturn("ks");
        when(definitions.getTable(0)).thenReturn("table_scylla_cdc_log");
        Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);
        ResultSet rows = mock(ResultSet.class);
        when(rows.getAvailableWithoutFetching()).thenReturn(1);
        when(rows.one()).thenReturn(row);
        return rows;
    }

    /** Makes {@code ks.t} a known base table without columns. */
    private void knowBaseTable() {
        KeyspaceMetadata keyspace = mock(KeyspaceMetadata.class);
        when(keyspace.getTable(Metadata.quote("t"))).thenReturn(mock(TableMetadata.class));
        when(metadata.getKeyspace(Metadata.quote("ks"))).thenReturn(keyspace);
    }

    /** Returns a CDC log row of {@code ks.t} with only the stream ID and the time. */
    private static Row cdcRow(UUID time) {
        ColumnDefinitions.Definition streamId = mock(ColumnDefinitions.Definition.class);
        when(streamId.getName()).thenReturn("cdc$stream_id");
        when(streamId.getType()).thenReturn(DataType.blob());
        ColumnDefinitions.Definition timeColumn = mock(ColumnDefinitions.Definition.class);
        when(timeColumn.getName()).thenReturn("cdc$time");
        when(timeColumn.getType()).thenReturn(DataType.timeuuid());
        ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        when(definitions.getKeyspace(0)).thenReturn("ks");
        when(definitions.getTable(0)).thenReturn("t_scylla_cdc_log");
        when(definitions.iterator()).thenAnswer(i -> Arrays.asList(streamId, timeColumn).iterator());
        // Stub-only: a skipped row is read many times, and recording each call would be slow.
        Row row = mock(Row.class, withSettings().stubOnly());
        when(row.getColumnDefinitions()).thenReturn(definitions);
        when(row.getObject(0)).thenAnswer(i -> ByteBuffer.wrap(STREAM_ID));
        when(row.getObject(1)).thenReturn(time);
        return row;
    }

    /** Returns a fully fetched page of {@code repeats} times {@code repeated}, then {@code rest}. */
    private static ResultSet resultSet(int repeats, Row repeated, Row... rest) {
        int size = repeats + rest.length;
        AtomicInteger read = new AtomicInteger();
        ResultSet rows = mock(ResultSet.class, withSettings().stubOnly());
        when(rows.getAvailableWithoutFetching()).thenAnswer(i -> size - read.get());
        when(rows.one()).thenAnswer(i -> {
            int index = read.getAndIncrement();
            return index < repeats ? repeated : rest[index - repeats];
        });
        when(rows.isFullyFetched()).thenReturn(true);
        return rows;
    }

    private static ChangeId changeId(UUID time) {
        return new ChangeId(new StreamId(ByteBuffer.wrap(STREAM_ID)), new ChangeTime(time));
    }

    private static UUID changeTime(CompletableFuture<Optional<RawChange>> change) throws Exception {
        return change.get(5, TimeUnit.SECONDS).get().getId().getChangeTime().getUUID();
    }

    private void assertFailure(CompletableFuture<?> result) {
        ExecutionException thrown = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertSame(failure, thrown.getCause());
    }

    private static Driver3WorkerCQL worker(Metadata metadata) {
        Cluster cluster = mock(Cluster.class);
        when(cluster.getMetadata()).thenReturn(metadata);
        Session driverSession = mock(Session.class);
        when(driverSession.getCluster()).thenReturn(cluster);
        Driver3Session session = mock(Driver3Session.class);
        when(session.getDriverSession()).thenReturn(driverSession);
        when(session.getConsistencyLevel()).thenReturn(ConsistencyLevel.LOCAL_QUORUM);
        return new Driver3WorkerCQL(session);
    }

    private static Task task() {
        GenerationId generation = new GenerationId(new Timestamp(new Date(0)));
        TaskId id = TaskId.legacyTabletTask(generation, new TableName("ks", "table"));
        return new Task(id, new TreeSet<>(), TaskState.createInitialFor(generation, 1000));
    }

    private static Task tabletTask() {
        GenerationId generation = new GenerationId(new Timestamp(new Date(0)));
        TaskId id = TaskId.forTabletStream(generation, 0, new TableName("ks", "table"));
        return new Task(id, new TreeSet<>(), TaskState.createInitialFor(generation, 1000));
    }
}
