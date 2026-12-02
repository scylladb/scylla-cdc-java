package com.scylladb.cdc.replicator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
public class ConsumerResourcesTest {
    @Test
    public void laterStartupFailureClosesStartedAndUnstartedConsumers() throws Exception {
        CountDownLatch stopped = new CountDownLatch(1);
        Thread worker = new Thread(() -> {
            try {
                stopped.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        List<String> closed = new ArrayList<>();
        RuntimeException startupFailure = new RuntimeException("later consumer startup");
        try (AutoCloseable workerCleanup = () -> {
            stopped.countDown();
            worker.join(2000);
            assertFalse(worker.isAlive());
        }) {
            RuntimeException actual = assertThrows(RuntimeException.class, () -> {
                try (Main.ConsumerResources consumers = new Main.ConsumerResources()) {
                    consumers.add(() -> {
                        stopped.countDown();
                        worker.join(2000);
                        assertFalse(worker.isAlive());
                        closed.add("started");
                    });
                    worker.start();
                    consumers.add(() -> closed.add("unstarted"));
                    throw startupFailure;
                }
            });
            assertSame(startupFailure, actual);
            assertEquals(Arrays.asList("unstarted", "started"), closed);
            assertFalse(worker.isAlive());
        }
    }

    @Test
    public void normalShutdownClosesConsumersBeforeDestination() throws Exception {
        List<String> closed = new ArrayList<>();
        try (AutoCloseable destination = () -> closed.add("destination");
             Main.ConsumerResources consumers = new Main.ConsumerResources()) {
            consumers.add(() -> closed.add("first"));
            consumers.add(() -> closed.add("second"));
            assertTrue(closed.isEmpty());
        }
        assertEquals(Arrays.asList("second", "first", "destination"), closed);
    }

    @Test
    public void startupFailureRetainsAllCleanupFailures() {
        RuntimeException startupFailure = new RuntimeException("startup");
        RuntimeException first = new RuntimeException("first close");
        AssertionError second = new AssertionError("second close");
        List<String> closed = new ArrayList<>();
        RuntimeException actual = assertThrows(RuntimeException.class, () -> {
            try (Main.ConsumerResources consumers = new Main.ConsumerResources()) {
                consumers.add(() -> closed.add("first"));
                consumers.add(() -> { throw first; });
                consumers.add(() -> { throw second; });
                throw startupFailure;
            }
        });
        assertSame(startupFailure, actual);
        assertArrayEquals(new Throwable[]{second}, actual.getSuppressed());
        assertArrayEquals(new Throwable[]{first}, second.getSuppressed());
        assertEquals(Arrays.asList("first"), closed);
    }

    @Test
    public void interruptionDuringCloseStillClosesEarlierConsumers() {
        InterruptedException interrupted = new InterruptedException("close");
        List<String> closed = new ArrayList<>();
        try {
            InterruptedException actual = assertThrows(InterruptedException.class, () -> {
                try (Main.ConsumerResources consumers = new Main.ConsumerResources()) {
                    consumers.add(() -> {
                        assertFalse(Thread.currentThread().isInterrupted());
                        closed.add("first");
                    });
                    consumers.add(() -> { throw interrupted; });
                }
            });
            assertSame(interrupted, actual);
            assertEquals(Arrays.asList("first"), closed);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void normalShutdownReportsCleanupFailureAfterClosingRemainingConsumers() {
        RuntimeException failure = new RuntimeException("close");
        List<String> closed = new ArrayList<>();
        RuntimeException actual = assertThrows(RuntimeException.class, () -> {
            try (Main.ConsumerResources consumers = new Main.ConsumerResources()) {
                consumers.add(() -> closed.add("first"));
                consumers.add(() -> { throw failure; });
            }
        });
        assertSame(failure, actual);
        assertEquals(Arrays.asList("first"), closed);
    }
}
