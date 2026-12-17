package com.scylladb.cdc.lib;

import com.scylladb.cdc.cql.WorkerCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.VNodeId;
import com.scylladb.cdc.model.worker.Task;
import com.scylladb.cdc.model.worker.TaskState;
import com.scylladb.cdc.model.worker.Worker;
import com.scylladb.cdc.model.worker.WorkerConfiguration;
import com.scylladb.cdc.transport.CoordinationGroup;
import com.scylladb.cdc.transport.CoordinationNamespaces;
import com.scylladb.cdc.transport.GroupedTasks;
import com.scylladb.cdc.transport.TaskAbortedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for the state-delegation behaviour of {@link LocalTransport} when using
 * a {@link StoreBackedTaskStateBackend}.
 *
 * <p>Uses a simple in-process {@link CDCStateStore} spy to verify that
 * {@code setState}, {@code updateState}, {@code moveStateToNextWindow},
 * and {@code getTaskStates} all delegate correctly to the store, and that
 * {@link TaskAbortedException} is thrown for inactive tasks without requiring a
 * store read.
 */
class LocalTransportWithStoreTest {

    /** Minimal recording CDCStateStore for verification. */
    static class RecordingStateStore implements CDCStateStore {
        final Map<TaskId, TaskState> states = new ConcurrentHashMap<>();
        int saveCount = 0;
        int deleteCount = 0;
        int deleteAttempts = 0;
        int deleteFailuresRemaining = 0;
        Set<TaskId> statesRequiredBeforeDelete = Collections.emptySet();
        boolean requiredStatesPresentAtDelete = false;
        boolean failSecondTabletTaskSave = false;
        int tabletTaskSaveCount = 0;

        @Override
        public Map<TaskId, TaskState> loadTaskStates(Set<TaskId> tasks) {
            Map<TaskId, TaskState> result = new HashMap<>();
            for (TaskId t : tasks) {
                if (states.containsKey(t)) result.put(t, states.get(t));
            }
            return result;
        }

        @Override
        public void saveTaskState(TaskId task, TaskState state) {
            if (task.isTabletStreamTask() && failSecondTabletTaskSave
                    && tabletTaskSaveCount++ == 1) {
                throw new IllegalStateException("injected replacement checkpoint failure");
            }
            saveCount++;
            states.put(task, state);
        }

        @Override
        public void deleteTaskStates(Set<TaskId> tasks) {
            deleteAttempts++;
            requiredStatesPresentAtDelete = states.keySet().containsAll(statesRequiredBeforeDelete);
            if (deleteFailuresRemaining > 0) {
                deleteFailuresRemaining--;
                throw new IllegalStateException("injected legacy checkpoint cleanup failure");
            }
            deleteCount += tasks.size();
            tasks.forEach(states::remove);
        }

        @Override public Optional<GenerationId> loadGenerationId() { return Optional.empty(); }
        @Override public void saveGenerationId(GenerationId id) {}
        @Override public Optional<GenerationId> loadGenerationId(TableName table) { return Optional.empty(); }
        @Override public void saveGenerationId(TableName table, GenerationId id) {}
    }

    /** Store that pre-seeds a persisted vnode generation ID for restart tests. */
    static class PreseededStateStore extends RecordingStateStore {
        private final GenerationId persistedGen;
        private final Map<TableName, GenerationId> persistedTableGens;

        PreseededStateStore(GenerationId persistedGen) {
            this(persistedGen, new HashMap<>());
        }

        PreseededStateStore(GenerationId persistedGen, Map<TableName, GenerationId> persistedTableGens) {
            this.persistedGen = persistedGen;
            this.persistedTableGens = persistedTableGens;
        }

        @Override
        public Optional<GenerationId> loadGenerationId() {
            return Optional.of(persistedGen);
        }

        @Override
        public Optional<GenerationId> loadGenerationId(TableName table) {
            return Optional.ofNullable(persistedTableGens.get(table));
        }
    }

    private RecordingStateStore store;
    private LocalTransport transport;
    private TaskId taskId;
    private TaskState taskState;

    @BeforeEach
    void setUp() {
        store = new RecordingStateStore();
        Supplier<ScheduledExecutorService> exec = () -> new ScheduledThreadPoolExecutor(1);
        transport = new LocalTransport(
                com.scylladb.cdc.model.worker.WorkerConfiguration.builder()
                        .withConsumer(change -> java.util.concurrent.CompletableFuture.completedFuture(null)),
                exec,
                new StoreBackedTaskStateBackend(store));

        GenerationId gen = new GenerationId(new Timestamp(new Date(1_700_000_000_000L)));
        taskId = new TaskId(gen, new VNodeId(0), new TableName("ks", "tbl"));
        Timestamp start = new Timestamp(new Date(1_000L));
        Timestamp end = new Timestamp(new Date(2_000L));
        taskState = new TaskState(start, end, Optional.empty());
    }

    @Test
    void setState_delegatesToStore_andMarksActive() {
        transport.setState(taskId, taskState);
        assertEquals(1, store.saveCount);
        assertTrue(store.states.containsKey(taskId));
    }

    @Test
    void getTaskStates_delegatesToStore() {
        store.states.put(taskId, taskState);
        Map<TaskId, TaskState> result = transport.getTaskStates(Set.of(taskId));
        assertEquals(1, result.size());
        assertSame(taskState, result.get(taskId));
    }

    @Test
    void tabletMigration_persistsReplacementCheckpointsBeforeDeletingLegacyCheckpoint()
            throws Exception {
        GenerationId generation = taskId.getGenerationId();
        TaskId legacyTask = TaskId.legacyTabletTask(generation, taskId.getTable());
        Map<TaskId, SortedSet<StreamId>> taskMap = tabletTasks(generation, taskId.getTable());
        store.states.put(legacyTask, taskState);
        store.statesRequiredBeforeDelete = taskMap.keySet();

        Worker worker = migrationWorker(transport, generation);
        try {
            worker.addTasks(coordinatedTasks(taskMap, generation, legacyTask));

            assertTrue(store.requiredStatesPresentAtDelete);
            assertTrue(store.states.keySet().containsAll(taskMap.keySet()));
            assertFalse(store.states.containsKey(legacyTask));
            assertEquals(1, store.deleteCount);
        } finally {
            worker.stop();
        }
    }

    @Test
    void tabletMigration_retiresLegacyCheckpointAfterRestartWithAllReplacements()
            throws Exception {
        GenerationId generation = taskId.getGenerationId();
        TaskId legacyTask = TaskId.legacyTabletTask(generation, taskId.getTable());
        Map<TaskId, SortedSet<StreamId>> taskMap = tabletTasks(generation, taskId.getTable());
        store.states.put(legacyTask, taskState);
        taskMap.keySet().forEach(replacement -> store.states.put(replacement, taskState));
        store.statesRequiredBeforeDelete = taskMap.keySet();

        Worker worker = migrationWorker(transport, generation);
        try {
            worker.addTasks(coordinatedTasks(taskMap, generation, legacyTask));

            assertTrue(store.requiredStatesPresentAtDelete);
            assertFalse(store.states.containsKey(legacyTask));
            assertTrue(store.states.keySet().containsAll(taskMap.keySet()));
            assertEquals(1, store.deleteCount);
        } finally {
            worker.stop();
        }
    }

    @Test
    void tabletMigration_keepsLegacyCheckpointWhenReplacementPersistenceFails() {
        GenerationId generation = taskId.getGenerationId();
        TaskId legacyTask = TaskId.legacyTabletTask(generation, taskId.getTable());
        Map<TaskId, SortedSet<StreamId>> taskMap = tabletTasks(generation, taskId.getTable());
        store.states.put(legacyTask, taskState);
        store.statesRequiredBeforeDelete = taskMap.keySet();
        store.failSecondTabletTaskSave = true;

        Worker worker = migrationWorker(transport, generation);
        try {
            assertThrows(IllegalStateException.class,
                    () -> worker.addTasks(coordinatedTasks(taskMap, generation, legacyTask)));

            assertTrue(store.states.containsKey(legacyTask));
            assertEquals(0, store.deleteCount);
            assertEquals(1, store.states.keySet().stream()
                    .filter(TaskId::isTabletStreamTask)
                    .count());
        } finally {
            worker.stop();
        }
    }

    @Test
    void tabletMigration_cleanupFailureDoesNotAbortAndIsRetried() throws Exception {
        GenerationId generation = taskId.getGenerationId();
        TaskId legacyTask = TaskId.legacyTabletTask(generation, taskId.getTable());
        Map<TaskId, SortedSet<StreamId>> taskMap = tabletTasks(generation, taskId.getTable());
        store.states.put(legacyTask, taskState);
        store.statesRequiredBeforeDelete = taskMap.keySet();
        store.deleteFailuresRemaining = 1;

        PendingReaderWorkerCQL firstWorkerCQL = new PendingReaderWorkerCQL();
        Worker firstWorker = migrationWorker(transport, generation, firstWorkerCQL);
        try {
            firstWorker.addTasks(coordinatedTasks(taskMap, generation, legacyTask));

            assertTrue(store.requiredStatesPresentAtDelete);
            assertTrue(store.states.keySet().containsAll(taskMap.keySet()));
            assertTrue(store.states.containsKey(legacyTask));
            assertEquals(1, store.deleteAttempts);
            assertEquals(0, store.deleteCount);
            // Initial actions are submitted, not awaited, so readers are created asynchronously.
            await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> firstWorkerCQL.readerCreationCount.get() == taskMap.size());
        } finally {
            firstWorker.stop();
        }

        Worker restartedWorker = migrationWorker(transport, generation);
        try {
            restartedWorker.addTasks(coordinatedTasks(taskMap, generation, legacyTask));

            assertFalse(store.states.containsKey(legacyTask));
            assertTrue(store.states.keySet().containsAll(taskMap.keySet()));
            assertEquals(2, store.deleteAttempts);
            assertEquals(1, store.deleteCount);
        } finally {
            restartedWorker.stop();
        }
    }

    @Test
    void updateState_afterSetState_delegatesToStore() {
        transport.setState(taskId, taskState);
        Timestamp newEnd = new Timestamp(new Date(3_000L));
        TaskState updated = new TaskState(taskState.getWindowStartTimestamp(), newEnd, Optional.empty());
        transport.updateState(taskId, updated);
        assertEquals(2, store.saveCount);
        assertEquals(3_000L, store.states.get(taskId).getWindowEndTimestamp().toDate().getTime());
    }

    @Test
    void updateState_withoutSetState_throwsTaskAbortedException() {
        assertThrows(TaskAbortedException.class,
                () -> transport.updateState(taskId, taskState));
        // Store must NOT be called for the update
        assertEquals(0, store.saveCount);
    }

    @Test
    void moveStateToNextWindow_afterSetState_delegatesToStore() {
        transport.setState(taskId, taskState);
        Timestamp newEnd = new Timestamp(new Date(4_000L));
        TaskState next = new TaskState(taskState.getWindowStartTimestamp(), newEnd, Optional.empty());
        transport.moveStateToNextWindow(taskId, next);
        assertEquals(2, store.saveCount);
    }

    @Test
    void moveStateToNextWindow_withoutSetState_throwsTaskAbortedException() {
        assertThrows(TaskAbortedException.class,
                () -> transport.moveStateToNextWindow(taskId, taskState));
    }

    @Test
    void constructor_loadsPersistedGenerationId_fromStore() {
        GenerationId persistedGen = new GenerationId(new Timestamp(new Date(1_600_000_000_000L)));
        PreseededStateStore seededStore = new PreseededStateStore(persistedGen);
        Supplier<ScheduledExecutorService> exec = () -> new ScheduledThreadPoolExecutor(1);
        LocalTransport t = new LocalTransport(
                com.scylladb.cdc.model.worker.WorkerConfiguration.builder()
                        .withConsumer(change -> java.util.concurrent.CompletableFuture.completedFuture(null)),
                exec,
                new StoreBackedTaskStateBackend(seededStore));

        // getCurrentGenerationId() (vnode path) should return the persisted generation
        Optional<GenerationId> loaded = t.getCurrentGenerationId();
        assertTrue(loaded.isPresent(), "Expected persisted generation ID to be loaded on startup");
        assertEquals(persistedGen, loaded.get());
    }

    @Test
    void getCurrentGenerationId_tablet_fallsBackToStore() {
        TableName table = new TableName("ks", "tbl");
        GenerationId vnodeGen = new GenerationId(new Timestamp(new Date(1_600_000_000_000L)));
        GenerationId tabletGen = new GenerationId(new Timestamp(new Date(1_700_000_000_000L)));
        Map<TableName, GenerationId> tableGens = new HashMap<>();
        tableGens.put(table, tabletGen);
        PreseededStateStore seededStore = new PreseededStateStore(vnodeGen, tableGens);
        Supplier<ScheduledExecutorService> exec = () -> new ScheduledThreadPoolExecutor(1);
        LocalTransport t = new LocalTransport(
                com.scylladb.cdc.model.worker.WorkerConfiguration.builder()
                        .withConsumer(change -> java.util.concurrent.CompletableFuture.completedFuture(null)),
                exec,
                new StoreBackedTaskStateBackend(seededStore));

        // Before configureWorkers, currentGenerationByTable is empty — should fall back to store
        Optional<GenerationId> loaded = t.getCurrentGenerationId(table);
        assertTrue(loaded.isPresent(), "Expected per-table generation ID to be loaded from store");
        assertEquals(tabletGen, loaded.get());

        // Unknown table should return empty (not in store's map)
        TableName other = new TableName("ks", "other_tbl");
        assertFalse(t.getCurrentGenerationId(other).isPresent());
    }

    @Test
    void getCurrentGenerationId_tablet_noStore_returnsEmpty() {
        Supplier<ScheduledExecutorService> exec = () -> new ScheduledThreadPoolExecutor(1);
        LocalTransport t = new LocalTransport(
                com.scylladb.cdc.model.worker.WorkerConfiguration.builder()
                        .withConsumer(change -> java.util.concurrent.CompletableFuture.completedFuture(null)),
                exec);

        TableName table = new TableName("ks", "tbl");
        assertFalse(t.getCurrentGenerationId(table).isPresent());
    }

    private static Map<TaskId, SortedSet<StreamId>> tabletTasks(
            GenerationId generation, TableName table) {
        Map<TaskId, SortedSet<StreamId>> tasks = new HashMap<>();
        tasks.put(TaskId.forTabletStream(generation, 0, table),
                singletonStream(tabletStream(1)));
        tasks.put(TaskId.forTabletStream(generation, 1, table),
                singletonStream(tabletStream(2)));
        return tasks;
    }

    private static GroupedTasks coordinatedTasks(
            Map<TaskId, SortedSet<StreamId>> tasks,
            GenerationId generation,
            TaskId legacyTask) {
        CoordinationGroup<TaskId, TaskId> group = new CoordinationGroup<>(
                CoordinationNamespaces.TABLET_TASK_STATE_MIGRATION,
                legacyTask,
                tasks.keySet());
        return new GroupedTasks(tasks, generation, Collections.singleton(group));
    }

    private static SortedSet<StreamId> singletonStream(StreamId stream) {
        return new TreeSet<>(Collections.singleton(stream));
    }

    private static StreamId tabletStream(long token) {
        ByteBuffer value = ByteBuffer.allocate(16);
        value.putLong(token);
        value.putLong(1L);
        value.flip();
        return new StreamId(value);
    }

    private static Worker migrationWorker(LocalTransport transport, GenerationId generation) {
        return migrationWorker(transport, generation, new PendingReaderWorkerCQL());
    }

    private static Worker migrationWorker(LocalTransport transport, GenerationId generation,
                                          PendingReaderWorkerCQL workerCQL) {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        WorkerConfiguration configuration = WorkerConfiguration.builder()
                .withCQL(workerCQL)
                .withTransport(transport)
                .withConsumer(change -> CompletableFuture.completedFuture(null))
                .withExecutorService(executor)
                .withClock(Clock.fixed(
                        Instant.ofEpochMilli(generation.getGenerationStart().toDate().getTime()
                                + 100_000L),
                        ZoneOffset.UTC))
                .build();
        return new Worker(configuration);
    }

    private static final class PendingReaderWorkerCQL implements WorkerCQL {
        private final AtomicInteger readerCreationCount = new AtomicInteger();

        @Override
        public void prepare(Set<TableName> tables) {
        }

        @Override
        public CompletableFuture<Reader> createReader(Task task) {
            readerCreationCount.incrementAndGet();
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<Optional<Long>> fetchTableTTL(TableName tableName) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }
}
