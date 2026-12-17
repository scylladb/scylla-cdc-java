package com.scylladb.cdc.lib;

import com.google.common.util.concurrent.Uninterruptibles;
import com.scylladb.cdc.cql.WorkerCQL;
import com.scylladb.cdc.cql.driver3.BaseScyllaIntegrationTest;
import com.scylladb.cdc.cql.driver3.Driver3Session;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.worker.Task;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class CDCConsumerShutdownIT extends BaseScyllaIntegrationTest {
    private BlockingWorker cql;
    private CDCConsumer consumer;
    private Thread closer;
    private ScheduledExecutorService executor;
    private Object originalDriverSession;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void interruptedMasterJoinStillWaitsForMasterAndClosesSession(boolean alreadyInterrupted) throws Exception {
        cql = new BlockingWorker(true);
        consumer = consumer(cql);
        AtomicReference<Throwable> result = new AtomicReference<>();
        closer = closer(consumer, alreadyInterrupted, result);
        consumer.start();
        assertTrue(cql.entered.await(10, TimeUnit.SECONDS));
        Thread master = (Thread) field(consumer, "master");
        closer.start();
        await().alias("closer waiting for master").atMost(10, TimeUnit.SECONDS)
                .until(() -> closer.getState() == Thread.State.WAITING);
        if (!alreadyInterrupted) {
            closer.interrupt();
            await().alias("uninterruptible master join").atMost(10, TimeUnit.SECONDS)
                    .until(() -> java.util.Arrays.stream(closer.getStackTrace())
                            .anyMatch(frame -> frame.getClassName().equals(Uninterruptibles.class.getName())));
            // A second interruption must not abandon the master join either.
            closer.interrupt();
        }
        assertFalse(sessionClosed(cql.session));
        cql.release.countDown();
        closer.join(10_000);
        assertFalse(closer.isAlive());
        assertInstanceOf(InterruptedException.class, result.get());
        assertFalse(master.isAlive());
        assertNull(field(consumer, "master"));
        assertTrue(sessionClosed(cql.session));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void interruptedWorkerTerminationStillClosesSession(boolean failSessionClose) throws Exception {
        cql = new BlockingWorker(false);
        consumer = consumer(cql);
        AtomicReference<Throwable> result = new AtomicReference<>();
        closer = closer(consumer, false, result);
        RuntimeException closeFailure = new RuntimeException("session close failed");
        if (failSessionClose) {
            failSessionClose(closeFailure);
        }
        consumer.start();
        LocalTransport transport = (LocalTransport) field(consumer, "transport");
        await().alias("worker startup").atMost(10, TimeUnit.SECONDS)
                .until(() -> fieldUnchecked(transport, "currentWorker") != null);
        executor = (ScheduledExecutorService) field(field(transport, "currentWorker"), "executor");
        executor.execute(cql::block);
        assertTrue(cql.entered.await(10, TimeUnit.SECONDS));
        closer.start();
        await().alias("worker termination wait").atMost(10, TimeUnit.SECONDS)
                .until(() -> fieldUnchecked(consumer, "master") == null
                        && closer.getState() == Thread.State.TIMED_WAITING);
        closer.interrupt();
        closer.join(10_000);
        assertFalse(closer.isAlive());
        assertInstanceOf(InterruptedException.class, result.get());
        cql.release.countDown();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        if (failSessionClose) {
            assertArrayEquals(new Throwable[]{closeFailure}, result.get().getSuppressed());
        }
        assertTrue(transport.isReadyToStart());
        assertTrue(sessionClosed(cql.session));
    }

    @Test
    void stopInterruptsBlockedWorkerAction() throws Exception {
        cql = new BlockingWorker(false);
        consumer = consumer(cql);
        AtomicReference<Throwable> result = new AtomicReference<>();
        closer = closer(consumer, false, result);
        consumer.start();
        LocalTransport transport = (LocalTransport) field(consumer, "transport");
        await().alias("worker startup").atMost(10, TimeUnit.SECONDS)
                .until(() -> fieldUnchecked(transport, "currentWorker") != null);
        executor = (ScheduledExecutorService) field(field(transport, "currentWorker"), "executor");
        executor.execute(cql::blockInterruptibly);
        assertTrue(cql.entered.await(10, TimeUnit.SECONDS));
        closer.start();
        closer.join(10_000);
        assertFalse(closer.isAlive(), "close() must not wait for an interruptible action");
        assertNull(result.get());
        assertTrue(cql.interrupted.get(), "Worker.stop() must interrupt the blocked action");
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        assertTrue(sessionClosed(cql.session));
    }

    private CDCConsumer consumer(BlockingWorker cql) {
        driverSession.execute("CREATE TABLE ks.shutdown_test (pk int PRIMARY KEY) "
                + "WITH cdc = {'enabled': true}");
        return CDCConsumer.builder()
                .addContactPoint(libraryConfigurationBuilder().build().contactPoints.get(0))
                .addTable("ks", "shutdown_test")
                .withWorkersCount(1)
                .withRawChangeConsumer(change -> CompletableFuture.completedFuture(null))
                .withWorkerCQLProvider(session -> {
                    cql.session = session;
                    return cql;
                }).build();
    }

    private static Thread closer(CDCConsumer consumer, boolean interrupted,
                                 AtomicReference<Throwable> result) {
        Thread thread = new Thread(() -> {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            try {
                consumer.close();
            } catch (Throwable e) {
                result.set(e);
            }
        }, "consumer-closer");
        thread.setDaemon(true);
        return thread;
    }

    @AfterEach
    void cleanup() throws Exception {
        if (cql != null) {
            cql.release.countDown();
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        if (closer != null) {
            closer.join(10_000);
        }
        if (originalDriverSession != null) {
            Field driverSession = Driver3Session.class.getDeclaredField("driverSession");
            driverSession.setAccessible(true);
            driverSession.set(cql.session, originalDriverSession);
        }
        if (consumer != null) {
            AtomicReference<Throwable> result = new AtomicReference<>();
            Thread cleanup = closer(consumer, false, result);
            cleanup.start();
            cleanup.join(10_000);
            assertFalse(cleanup.isAlive(), "Consumer cleanup exceeded its deadline");
            assertNull(result.get(), "Consumer cleanup failed");
        }
        if (executor != null) {
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private void failSessionClose(RuntimeException failure) throws Exception {
        Field driverSession = Driver3Session.class.getDeclaredField("driverSession");
        driverSession.setAccessible(true);
        originalDriverSession = driverSession.get(cql.session);
        Class<?> sessionInterface = driverSession.getType();
        Object proxy = Proxy.newProxyInstance(sessionInterface.getClassLoader(),
                new Class<?>[]{sessionInterface}, (ignored, method, arguments) -> {
                    try {
                        Object value = method.invoke(originalDriverSession, arguments);
                        if (method.getName().equals("close")) {
                            throw failure;
                        }
                        return value;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        driverSession.set(cql.session, proxy);
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static Object fieldUnchecked(Object target, String name) {
        try {
            return field(target, name);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    private static boolean sessionClosed(Driver3Session session) throws Exception {
        Method method = Driver3Session.class.getDeclaredMethod("getDriverSession");
        method.setAccessible(true);
        Object driver = method.invoke(session);
        Method isClosed = driver.getClass().getMethod("isClosed");
        isClosed.setAccessible(true);
        return (boolean) isClosed.invoke(driver);
    }

    private static final class BlockingWorker implements WorkerCQL {
        private final boolean blockPreparation;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private Driver3Session session;
        private final AtomicBoolean interrupted = new AtomicBoolean();

        private BlockingWorker(boolean blockPreparation) {
            this.blockPreparation = blockPreparation;
        }

        private void block() {
            entered.countDown();
            Uninterruptibles.awaitUninterruptibly(release);
        }

        private void blockInterruptibly() {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                interrupted.set(true);
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void prepare(Set<TableName> tables) {
            if (blockPreparation) {
                block();
            }
        }

        @Override
        public CompletableFuture<Reader> createReader(Task task) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<Optional<Long>> fetchTableTTL(TableName table) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }
}
