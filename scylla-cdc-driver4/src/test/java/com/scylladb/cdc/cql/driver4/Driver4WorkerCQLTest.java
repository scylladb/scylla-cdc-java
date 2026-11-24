package com.scylladb.cdc.cql.driver4;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.worker.RawChange;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Driver4WorkerCQLTest {
    private static final int INT = ProtocolConstants.DataType.INT;
    private static final int VARCHAR = ProtocolConstants.DataType.VARCHAR;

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

    // Each expected query is what 3.x QueryBuilder prints for the same table.
    @Test
    public void testQueryQuotesNamesAs3x() {
        assertQuery("SELECT * FROM ks.t_scylla_cdc_log WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "t");
        assertQuery("SELECT * FROM \"select\".order_scylla_cdc_log WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "select", "order");
        assertQuery("SELECT * FROM \"Ks\".\"Tbl_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "Ks", "Tbl");
        assertQuery("SELECT * FROM ks.\"1events_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "1events");
        assertQuery("SELECT * FROM ks.\"with space_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "with space");
        assertQuery("SELECT * FROM ks.\"\"\"Q\"\"_scylla_cdc_log\" WHERE \"cdc$stream_id\"=? AND \"cdc$time\">? AND \"cdc$time\"<=?;",
                "ks", "\"Q\"");
    }

    private static void assertQuery(String expected, String keyspace, String table) {
        assertEquals(expected, Driver4WorkerCQL.getStmt(new TableName(keyspace, table)));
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

    private static void assertFailsWith(Throwable expected, CompletableFuture<Optional<RawChange>> change) {
        // Bounded: before the fix, the future never completed.
        ExecutionException e = assertThrows(ExecutionException.class, () -> change.get(5, TimeUnit.SECONDS));
        assertSame(expected, e.getCause());
    }

    /**
     * Returns a worker whose session fails on any call.
     */
    private static Driver4WorkerCQL worker() {
        CqlSession session = (CqlSession) Proxy.newProxyInstance(CqlSession.class.getClassLoader(),
                new Class<?>[] {CqlSession.class}, (proxy, method, args) -> {
                    throw new UnsupportedOperationException(method.getName());
                });
        return new Driver4WorkerCQL(session, DefaultConsistencyLevel.ONE);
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
}
