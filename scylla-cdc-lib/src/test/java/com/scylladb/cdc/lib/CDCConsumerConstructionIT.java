package com.scylladb.cdc.lib;

import com.scylladb.cdc.cql.driver3.Driver3Session;
import com.scylladb.cdc.cql.driver3.Driver3WorkerCQL;
import com.scylladb.cdc.model.GenerationId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Method;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("integration")
@Timeout(30)
public class CDCConsumerConstructionIT {
    @Test
    public void closesSessionWhenTableValidationFails() throws Exception {
        AtomicReference<Driver3Session> session = new AtomicReference<>();
        try {
            assertThrows(IllegalArgumentException.class, () -> builder(session).build());
            assertClosed(session.get(), true);
        } finally {
            close(session.get());
        }
    }

    @Test
    public void closesSessionWhenWorkerProviderFails() throws Exception {
        assertProviderFailure(new IllegalStateException("provider failed"));
    }

    @Test
    public void closesSessionWhenWorkerProviderThrowsError() throws Exception {
        assertProviderFailure(new AssertionError("provider failed"));
    }

    @Test
    public void closesSessionWhenWorkerProviderThrowsCheckedException() throws Exception {
        assertProviderFailure(new Exception("provider failed"));
    }

    private void assertProviderFailure(Throwable failure) throws Exception {
        AtomicReference<Driver3Session> session = new AtomicReference<>();
        try {
            CDCConsumer.Builder builder = builder(session).addTable("ks", "table")
                    .withWorkerCQLProvider(connected -> {
                        session.set(connected);
                        return throwUnchecked(failure);
                    });
            assertSame(failure, assertThrows(failure.getClass(), builder::build));
            assertClosed(session.get(), true);
        } finally {
            close(session.get());
        }
    }

    @Test
    public void preservesOriginalFailureWhenSessionCloseFails() throws Exception {
        assertCloseFailure(new IllegalStateException("close failed"));
    }

    @Test
    public void preservesOriginalFailureWhenSessionCloseThrowsError() throws Exception {
        assertCloseFailure(new AssertionError("close failed"));
    }

    @Test
    public void preservesOriginalFailureWhenSessionCloseThrowsCheckedException() throws Exception {
        assertCloseFailure(new Exception("close failed"));
    }

    @Test
    public void preservesOriginalFailureWhenSessionCloseThrowsSameFailure() throws Exception {
        Exception failure = new Exception("provider and close failed");
        assertCloseFailure(failure, failure);
    }

    private void assertCloseFailure(Throwable closeFailure) throws Exception {
        assertCloseFailure(new IllegalStateException("provider failed"), closeFailure);
    }

    private void assertCloseFailure(Throwable failure, Throwable closeFailure) throws Exception {
        AtomicReference<Driver3Session> session = new AtomicReference<>();
        CDCConsumer.Builder builder = builder(session).addTable("ks", "table")
                .withWorkerCQLProvider(connected -> throwUnchecked(failure));
        try {
            assertSame(failure, assertThrows(failure.getClass(), () -> builder.build(configuration -> {
                Driver3Session connected = new Driver3Session(configuration) {
                    @Override
                    public void close() {
                        super.close();
                        throwUnchecked(closeFailure);
                    }
                };
                session.set(connected);
                return connected;
            })));
            assertArrayEquals(failure == closeFailure ? new Throwable[0] : new Throwable[]{closeFailure},
                    failure.getSuppressed());
            assertClosed(session.get(), true);
        } finally {
            try {
                close(session.get());
            } catch (Throwable cleanupFailure) {
                assertSame(closeFailure, cleanupFailure);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <T, E extends Throwable> T throwUnchecked(Throwable failure) throws E {
        throw (E) failure;
    }

    @Test
    public void closesSessionWhenStateStoreFails() throws Exception {
        AtomicReference<Driver3Session> session = new AtomicReference<>();
        IllegalStateException failure = new IllegalStateException("store unavailable");
        try {
            CDCConsumer.Builder builder = builder(session).addTable("ks", "table")
                    .withStateStore(new InMemoryStateStore() {
                        @Override
                        public Optional<GenerationId> loadGenerationId() {
                            throw failure;
                        }
                    });
            assertSame(failure, assertThrows(IllegalStateException.class, builder::build));
            assertClosed(session.get(), true);
        } finally {
            close(session.get());
        }
    }

    @Test
    public void successfulConsumerOwnsSessionUntilClosed() throws Exception {
        AtomicReference<Driver3Session> session = new AtomicReference<>();
        try {
            try (CDCConsumer consumer = builder(session).addTable("ks", "table").build()) {
                assertClosed(session.get(), false);
            }
            assertClosed(session.get(), true);
        } finally {
            close(session.get());
        }
    }

    private CDCConsumer.Builder builder(AtomicReference<Driver3Session> session) {
        return CDCConsumer.builder()
                .addContactPoint(System.getProperty("scylla.docker.hostname"),
                        Integer.parseInt(System.getProperty("scylla.docker.port")))
                .withRawChangeConsumer(change -> CompletableFuture.completedFuture(null))
                .withWorkerCQLProvider(connected -> {
                    session.set(connected);
                    return new Driver3WorkerCQL(connected);
                });
    }

    private static void close(Driver3Session session) {
        if (session != null) {
            session.close();
        }
    }

    private static void assertClosed(Driver3Session session, boolean expected) throws Exception {
        assertNotNull(session, "construction reached the connected session");
        // The packaged backend relocates driver types; inspect them without fixture casts.
        Method accessor = Driver3Session.class.getDeclaredMethod("getDriverSession");
        accessor.setAccessible(true);
        Object driverSession = accessor.invoke(session);
        assertEquals(expected, invoke(driverSession, "isClosed"));
        assertEquals(expected, invoke(invoke(driverSession, "getCluster"), "isClosed"));
    }

    private static Object invoke(Object target, String method) throws Exception {
        Method accessor = target.getClass().getMethod(method);
        accessor.setAccessible(true);
        return accessor.invoke(target);
    }
}
