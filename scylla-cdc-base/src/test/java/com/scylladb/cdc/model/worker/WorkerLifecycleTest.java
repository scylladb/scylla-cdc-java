package com.scylladb.cdc.model.worker;

import com.scylladb.cdc.cql.MockWorkerCQL;
import com.scylladb.cdc.cql.WorkerCQL;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.master.MockGenerationMetadata;
import com.scylladb.cdc.transport.GroupedTasks;
import com.scylladb.cdc.transport.MockWorkerTransport;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.Date;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

public class WorkerLifecycleTest {
    private static final long TIMEOUT_SECONDS = 5;

    private static GroupedTasks tasks() {
        return MockGenerationMetadata.generationMetadataToWorkerTasks(
                MockGenerationMetadata.mockGenerationMetadata(new Timestamp(new Date(0)),
                        Optional.empty(), 1, 1),
                Collections.singleton(new TableName("ks", "t")));
    }

    private static Worker worker(ScheduledThreadPoolExecutor executor, MockWorkerCQL cql,
                                 MockWorkerTransport transport) {
        return new Worker(WorkerConfiguration.builder()
                .withExecutorService(executor)
                .withCQL(cql)
                .withTransport(transport)
                .withConsumer(Consumer.syncRawChangeConsumer(change -> {}))
                .withClock(Clock.fixed(Instant.ofEpochMilli(1_000_000), ZoneOffset.UTC))
                .withMinimalWaitForWindowMs(0)
                .build());
    }

    @Test
    public void interruptWhileActionsAreQueuedStopsWorker() throws Exception {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
        CountDownLatch occupied = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        executor.submit(() -> {
            occupied.countDown();
            release.await();
            return null;
        });
        Worker worker = worker(executor, new MockWorkerCQL(), new MockWorkerTransport());
        AtomicBoolean interruptPreserved = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread runner = runner(worker, interruptPreserved, failure);
        try {
            assertTrue(occupied.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            runner.start();
            // The occupied executor keeps the first action queued.
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> !executor.getQueue().isEmpty());
            runner.interrupt();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            assertStopped(worker, executor, runner, interruptPreserved, failure);
        } finally {
            release.countDown();
            runner.interrupt();
            worker.stop();
            executor.shutdownNow();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        }
        assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
    }

    @Test
    public void stopFromAnotherThreadWhileActionsAreQueuedReturns() throws Exception {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
        CountDownLatch occupied = new CountDownLatch(1);
        executor.submit(() -> {
            occupied.countDown();
            new CountDownLatch(1).await();
            return null;
        });
        Worker worker = worker(executor, new MockWorkerCQL(), new MockWorkerTransport());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread runner = runner(worker, new AtomicBoolean(), failure);
        try {
            assertTrue(occupied.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            runner.start();
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> !executor.getQueue().isEmpty());
            // shutdownNow() drops the queued action; nothing may wait on it.
            worker.stop();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            assertFalse(runner.isAlive());
            assertNull(failure.get());
            assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } finally {
            runner.interrupt();
            worker.stop();
            executor.shutdownNow();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        }
    }

    @Test
    public void interruptDuringAwaitTerminationStopsPendingActionChain() throws Exception {
        CountDownLatch waiting = new CountDownLatch(1);
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1) {
            @Override
            public boolean awaitTermination(long timeout, TimeUnit unit)
                    throws InterruptedException {
                waiting.countDown();
                return super.awaitTermination(timeout, unit);
            }
        };
        CompletableFuture<WorkerCQL.Reader> reader = new CompletableFuture<>();
        CountDownLatch reading = new CountDownLatch(1);
        MockWorkerCQL cql = new MockWorkerCQL() {
            @Override
            public CompletableFuture<WorkerCQL.Reader> createReader(Task task) {
                reading.countDown();
                return reader;
            }
        };
        Worker worker = worker(executor, cql, new MockWorkerTransport());
        AtomicBoolean interruptPreserved = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread runner = runner(worker, interruptPreserved, failure);
        AtomicInteger readChanges = new AtomicInteger();
        try {
            runner.start();
            assertTrue(reading.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertTrue(waiting.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            runner.interrupt();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            assertStopped(worker, executor, runner, interruptPreserved, failure);
            reader.complete(() -> {
                readChanges.incrementAndGet();
                return CompletableFuture.completedFuture(Optional.empty());
            });
            assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            // This checks the shutdown path; executor shutdown also prevents a read without the shouldStop guard.
            assertEquals(0, readChanges.get());
        } finally {
            runner.interrupt();
            worker.stop();
            executor.shutdownNow();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        }
    }

    @Test
    public void stopDuringInitialActionSubmissionReturnsNormally() {
        AtomicReference<Worker> workerReference = new AtomicReference<>();
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1) {
            @Override
            public <T> Future<T> submit(Callable<T> task) {
                // Force stop after the run loop's stop check, before executor submission.
                workerReference.get().stop();
                return super.submit(task);
            }
        };
        Worker worker = worker(executor, new MockWorkerCQL(), new MockWorkerTransport());
        workerReference.set(worker);
        try {
            assertDoesNotThrow(() -> worker.run(tasks()));
            assertTrue(executor.isTerminated());
        } finally {
            worker.stop();
            executor.shutdownNow();
        }
    }

    @Test
    public void unexpectedInitialActionRejectionIsPropagated() {
        RejectedExecutionException failure = new RejectedExecutionException("injected rejection");
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1) {
            @Override
            public <T> Future<T> submit(Callable<T> task) {
                throw failure;
            }
        };
        Worker worker = worker(executor, new MockWorkerCQL(), new MockWorkerTransport());
        try {
            assertSame(failure, assertThrows(RejectedExecutionException.class,
                    () -> worker.run(tasks())));
            assertTrue(executor.isShutdown());
        } finally {
            worker.stop();
            executor.shutdownNow();
        }
    }

    @Test
    public void transportPollingFailureStopsWorker() throws Exception {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
        RuntimeException failure = new IllegalStateException("poll failed");
        MockWorkerCQL cql = new MockWorkerCQL() {
            @Override
            public CompletableFuture<WorkerCQL.Reader> createReader(Task task) {
                return new CompletableFuture<>();
            }
        };
        Worker worker = worker(executor, cql, new MockWorkerTransport() {
            @Override
            public boolean shouldStop() {
                throw failure;
            }
        });
        AtomicReference<Throwable> runnerFailure = new AtomicReference<>();
        Thread runner = runner(worker, new AtomicBoolean(), runnerFailure);
        try {
            runner.start();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            assertFalse(runner.isAlive());
            assertSame(failure, runnerFailure.get());
            assertTrue(executor.isShutdown());
            assertThrows(IllegalStateException.class, () -> worker.addTasks(tasks()));
            assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } finally {
            runner.interrupt();
            worker.stop();
            executor.shutdownNow();
            runner.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
        }
    }

    private static Thread runner(Worker worker, AtomicBoolean interruptPreserved,
                                 AtomicReference<Throwable> failure) {
        return new Thread(() -> {
            try {
                worker.run(tasks());
                interruptPreserved.set(Thread.currentThread().isInterrupted());
            } catch (Throwable t) {
                failure.set(t);
            }
        });
    }

    private static void assertStopped(Worker worker, ScheduledThreadPoolExecutor executor,
                                      Thread runner, AtomicBoolean interruptPreserved,
                                      AtomicReference<Throwable> failure) {
        assertFalse(runner.isAlive());
        assertNull(failure.get());
        assertTrue(interruptPreserved.get());
        assertTrue(executor.isShutdown());
        assertThrows(IllegalStateException.class, () -> worker.addTasks(tasks()));
    }
}
