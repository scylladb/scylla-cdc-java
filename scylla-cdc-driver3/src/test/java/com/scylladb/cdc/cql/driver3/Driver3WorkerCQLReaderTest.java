package com.scylladb.cdc.cql.driver3;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.google.common.util.concurrent.SettableFuture;
import com.scylladb.cdc.cql.WorkerCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.worker.Task;
import com.scylladb.cdc.model.worker.TaskState;
import org.junit.jupiter.api.Test;

import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class Driver3WorkerCQLReaderTest {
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
        when(metadata.getKeyspace("ks")).thenThrow(failure);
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
