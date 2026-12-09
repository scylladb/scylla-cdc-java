package com.scylladb.cdc.lib;

import com.scylladb.cdc.cql.MasterCQL;
import com.scylladb.cdc.cql.WorkerCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.master.GenerationMetadata;
import com.scylladb.cdc.model.master.HybridCDCMetadataModel;
import com.scylladb.cdc.model.master.Master;
import com.scylladb.cdc.model.master.MasterConfiguration;
import com.scylladb.cdc.model.worker.ChangeId;
import com.scylladb.cdc.model.worker.ChangeSchema;
import com.scylladb.cdc.model.worker.ChangeTime;
import com.scylladb.cdc.model.worker.RawChange;
import com.scylladb.cdc.model.worker.Task;
import com.scylladb.cdc.model.worker.TaskAndRawChangeConsumer;
import com.scylladb.cdc.model.worker.TaskState;
import com.scylladb.cdc.model.worker.WorkerConfiguration;
import com.scylladb.cdc.model.worker.cql.Cell;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link LocalTransport} with a store, reading tables each on its own across a migration. */
class HybridLocalTransportTest {
    private static final TableName MIGRATED = new TableName("ks_migrated", "t");
    private static final TableName BYSTANDER = new TableName("ks_vnodes", "t");
    private static final Timestamp EPOCH = new Timestamp(new Date(0));
    private static final long G1_START = 1_700_000_000_000L;
    private static final long T_S = G1_START + 60_000L;
    // A vnode generation with two vnodes, and the migrated table's first tablet stream set.
    private static final GenerationMetadata G1 = generation(G1_START, 0, 1);
    private static final GenerationMetadata S1 = generation(T_S, 0, 0);

    private final LocalTransportGenerationSwitchTest.FlakyStore store =
            new LocalTransportGenerationSwitchTest.FlakyStore();
    private final FakeMasterCQL cql = new FakeMasterCQL();
    private final List<ScheduledThreadPoolExecutor> executors = new CopyOnWriteArrayList<>();
    private final List<Thread> masters = new ArrayList<>();
    private LocalTransport transport;

    @AfterEach
    void stopMastersThenTransport() throws Exception {
        for (Thread master : masters) {
            master.interrupt();
            master.join(5_000);
            assertTrue(!master.isAlive(), "master thread still running");
        }
        if (transport != null) {
            transport.stop();
        }
    }

    @Test
    void migratedTableSwitchesAloneAfterItsVnodeTasksPassTs() throws Exception {
        cql.usesTablets.put(MIGRATED, true);
        cql.listings.put(MIGRATED, timestamps(EPOCH, ts(T_S)));
        cql.tableSets.put(MIGRATED, Collections.singletonList(S1));
        transport = newTransport();
        HybridCDCMetadataModel model = new HybridCDCMetadataModel(masterConfiguration(transport));
        runMaster(() -> {
            try {
                model.runMasterLoop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        await("both tables read G1, each on its own",
                () -> generationOf(MIGRATED).equals(Optional.of(G1.getId()))
                        && generationOf(BYSTANDER).equals(Optional.of(G1.getId()))
                        && stored(vnodeTaskIds(G1, MIGRATED)) && stored(vnodeTaskIds(G1, BYSTANDER)));
        int executorsBefore = executors.size();
        Map<TaskId, TaskState> bystanderStates = store.loadTaskStates(vnodeTaskIds(G1, BYSTANDER));
        store.ops.clear();

        consumedPast(vnodeTaskIds(G1, MIGRATED), T_S + 1_000L);

        await("the migrated table reads its tablet streams",
                () -> generationOf(MIGRATED).equals(Optional.of(S1.getId())) && stored(tabletTaskIds(S1, MIGRATED)));
        assertEquals(Arrays.asList("save " + MIGRATED + " " + S1.getId(),
                "delete " + new TreeSet<>(vnodeTaskIds(G1, MIGRATED))), store.ops.subList(0, 2));
        assertTrue(store.loadTaskStates(vnodeTaskIds(G1, MIGRATED)).isEmpty());
        // The other table, its checkpoints and the worker are untouched.
        assertEquals(Optional.of(G1.getId()), generationOf(BYSTANDER));
        assertEquals(bystanderStates, store.loadTaskStates(vnodeTaskIds(G1, BYSTANDER)));
        assertEquals(executorsBefore, executors.size());
    }

    @Test
    void vnodeModelHandsOverToPerTableReadingWithCheckpointsKept() throws Exception {
        transport = newTransport();
        Master master = new Master(masterConfiguration(transport));
        runMaster(master::run);

        Set<TaskId> allTasks = new HashSet<>(vnodeTaskIds(G1, MIGRATED));
        allTasks.addAll(vnodeTaskIds(G1, BYSTANDER));
        await("the vnode model reads G1 for both tables",
                () -> store.loadGenerationId().equals(Optional.of(G1.getId())) && stored(allTasks));
        assertEquals(1, executors.size());
        Map<TaskId, TaskState> checkpoints = new HashMap<>();
        allTasks.forEach(task -> checkpoints.put(task, windowAt(G1_START + 20_000L)));
        checkpoints.forEach(store::saveTaskState);

        // The migration of MIGRATED's keyspace is finalized.
        cql.usesTablets.put(MIGRATED, true);
        cql.listings.put(MIGRATED, timestamps(EPOCH));

        await("each table reads G1 on its own",
                () -> generationOf(MIGRATED).equals(Optional.of(G1.getId()))
                        && generationOf(BYSTANDER).equals(Optional.of(G1.getId())));
        await("the vnode model's worker is replaced", () -> executors.size() == 2);
        assertEquals(checkpoints, store.loadTaskStates(allTasks));
        assertTrue(store.ops.stream().noneMatch(op -> op.startsWith("delete")), () -> "deleted: " + store.ops);
    }

    // Real changes: none from T_s on may arrive before the slow last one before T_s is done.
    @Test
    void migratedTableDeliversItsVnodeChangesBeforeItsTabletChanges() throws Exception {
        cql.usesTablets.put(MIGRATED, true);
        cql.listings.put(MIGRATED, timestamps(EPOCH, ts(T_S)));
        cql.tableSets.put(MIGRATED, Collections.singletonList(S1));
        List<FakeChange> changes = Arrays.asList(
                new FakeChange(MIGRATED, G1, 0, G1_START + 10_000L),
                new FakeChange(MIGRATED, G1, 1, G1_START + 40_000L),
                new FakeChange(MIGRATED, G1, 0, T_S - 1),
                new FakeChange(MIGRATED, S1, 0, T_S),
                new FakeChange(MIGRATED, S1, 1, T_S + 10_000L),
                new FakeChange(BYSTANDER, G1, 0, G1_START + 5_000L),
                new FakeChange(BYSTANDER, G1, 1, T_S + 5_000L),
                new FakeChange(BYSTANDER, G1, 0, T_S + 40_000L));
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        TaskAndRawChangeConsumer consumer = (task, change) -> {
            String id = eventId(task.id.getTable(), change.getId().getChangeTime().getDate().getTime());
            events.add("received " + id);
            CompletableFuture<Void> consumed = change.getId().getChangeTime().getDate().getTime() == T_S - 1
                    ? CompletableFuture.runAsync(() -> { }, CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS))
                    : CompletableFuture.completedFuture(null);
            return consumed.thenRun(() -> events.add("consumed " + id));
        };
        // Windows up to two and a half minutes after T_s are past the confidence window.
        transport = newTransport(WorkerConfiguration.builder()
                .withCQL(new ChangesWorkerCQL(changes))
                .withConsumer(consumer)
                .withClock(Clock.fixed(Instant.ofEpochMilli(T_S + 180_000L), ZoneOffset.UTC)));
        Master master = new Master(masterConfiguration(transport));
        runMaster(master::run);

        Set<String> expected = new HashSet<>();
        changes.forEach(change -> expected.add("consumed " + eventId(change.table, change.millis)));
        await("every change consumed", () -> {
            synchronized (events) {
                return events.containsAll(expected);
            }
        });

        List<String> log;
        synchronized (events) {
            log = new ArrayList<>(events);
        }
        int lastVnodeConsumed = log.lastIndexOf("consumed " + eventId(MIGRATED, T_S - 1));
        int firstTabletReceived = Math.min(log.indexOf("received " + eventId(MIGRATED, T_S)),
                log.indexOf("received " + eventId(MIGRATED, T_S + 10_000L)));
        assertTrue(lastVnodeConsumed < firstTabletReceived, () -> "events: " + log);
    }

    private static String eventId(TableName table, long millis) {
        return table.keyspace + "." + table.name + "@" + millis;
    }

    private LocalTransport newTransport() {
        return newTransport(WorkerConfiguration.builder()
                .withCQL(new PendingWorkerCQL())
                .withConsumer(change -> CompletableFuture.completedFuture(null)));
    }

    private LocalTransport newTransport(WorkerConfiguration.Builder worker) {
        Supplier<ScheduledExecutorService> executorSupplier = () -> {
            ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1);
            executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            executors.add(executor);
            return executor;
        };
        return new LocalTransport(worker, executorSupplier, new StoreBackedTaskStateBackend(store));
    }

    private MasterConfiguration masterConfiguration(LocalTransport transport) {
        return MasterConfiguration.builder().withTransport(transport).withCQL(cql)
                .addTable(MIGRATED).addTable(BYSTANDER)
                .withSleepBeforeGenerationDoneMs(10).withSleepAfterExceptionMs(10).build();
    }

    private void runMaster(Runnable loop) {
        Thread thread = new Thread(loop, "hybrid-master-" + masters.size());
        masters.add(thread);
        thread.start();
    }

    private Optional<GenerationId> generationOf(TableName table) {
        return store.loadGenerationId(table);
    }

    private boolean stored(Set<TaskId> tasks) {
        return store.loadTaskStates(tasks).keySet().equals(tasks);
    }

    // Written straight to the store: the fake readers never return, so the worker writes nothing else.
    private void consumedPast(Set<TaskId> tasks, long windowStart) {
        tasks.forEach(task -> store.saveTaskState(task, windowAt(windowStart)));
    }

    private static TaskState windowAt(long start) {
        return new TaskState(ts(start), ts(start + 1_000L), Optional.empty());
    }

    private static void await(String condition, BooleanSupplier reached) throws InterruptedException {
        for (int i = 0; i < 500 && !reached.getAsBoolean(); i++) {
            Thread.sleep(10);
        }
        assertTrue(reached.getAsBoolean(), () -> condition + " not reached within 5 s");
    }

    private static Set<TaskId> vnodeTaskIds(GenerationMetadata generation, TableName table) {
        Set<TaskId> tasks = new HashSet<>();
        generation.getStreams().forEach(stream -> tasks.add(new TaskId(generation.getId(), stream.getVNodeId(), table)));
        return tasks;
    }

    private static Set<TaskId> tabletTaskIds(GenerationMetadata generation, TableName table) {
        Set<TaskId> tasks = new HashSet<>();
        for (int index = 0; index < generation.getStreams().size(); index++) {
            tasks.add(TaskId.forTabletStream(generation.getId(), index, table));
        }
        return tasks;
    }

    // Two streams, with the given vnode indexes.
    private static GenerationMetadata generation(long start, int firstVnode, int secondVnode) {
        SortedSet<StreamId> streams = new TreeSet<>(Arrays.asList(
                stream(start + 1, firstVnode), stream(start + 2, secondVnode)));
        return new GenerationMetadata(ts(start), Optional.empty(), streams);
    }

    // A version 1 stream ID: token, then random bits, the 22-bit vnode index and the version.
    private static StreamId stream(long token, int vnode) {
        ByteBuffer value = ByteBuffer.allocate(16);
        value.putLong(token);
        value.putLong(((long) vnode << 4) | 1L);
        value.flip();
        return new StreamId(value);
    }

    private static SortedSet<Timestamp> timestamps(Timestamp... timestamps) {
        return new TreeSet<>(Arrays.asList(timestamps));
    }

    private static Timestamp ts(long millis) {
        return new Timestamp(new Date(millis));
    }

    /** One vnode generation, G1, and whatever tablet stream sets and listings a test sets. */
    private static final class FakeMasterCQL implements MasterCQL {
        final Map<TableName, Boolean> usesTablets = new ConcurrentHashMap<>();
        final Map<TableName, SortedSet<Timestamp>> listings = new ConcurrentHashMap<>();
        final Map<TableName, List<GenerationMetadata>> tableSets = new ConcurrentHashMap<>();

        @Override
        public CompletableFuture<Optional<Long>> fetchTableTTL(TableName tableName) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<Throwable>> validateTable(TableName table) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public Boolean usesTablets(TableName tableName) {
            return usesTablets.getOrDefault(tableName, false);
        }

        @Override
        public CompletableFuture<Optional<GenerationId>> fetchFirstGenerationId() {
            return CompletableFuture.completedFuture(Optional.of(G1.getId()));
        }

        @Override
        public CompletableFuture<GenerationMetadata> fetchGenerationMetadata(GenerationId id) {
            return find(Collections.singletonList(G1), id);
        }

        @Override
        public CompletableFuture<Optional<Timestamp>> fetchGenerationEnd(GenerationId id) {
            return find(Collections.singletonList(G1), id).thenApply(GenerationMetadata::getEnd);
        }

        @Override
        public CompletableFuture<GenerationId> fetchFirstTableGenerationId(TableName table) {
            return CompletableFuture.completedFuture(tableSets.get(table).get(0).getId());
        }

        @Override
        public CompletableFuture<GenerationMetadata> fetchTableGenerationMetadata(TableName table, GenerationId id) {
            return find(tableSets.getOrDefault(table, Collections.emptyList()), id);
        }

        @Override
        public CompletableFuture<Optional<Timestamp>> fetchTableGenerationEnd(TableName table, GenerationId id) {
            return fetchTableGenerationMetadata(table, id).thenApply(GenerationMetadata::getEnd);
        }

        @Override
        public boolean supportsTableGenerationTimestamps() {
            return true;
        }

        @Override
        public CompletableFuture<SortedSet<Timestamp>> fetchTableGenerationTimestamps(TableName table) {
            return CompletableFuture.completedFuture(new TreeSet<>(listings.getOrDefault(table, new TreeSet<>())));
        }

        private static CompletableFuture<GenerationMetadata> find(List<GenerationMetadata> generations, GenerationId id) {
            CompletableFuture<GenerationMetadata> result = new CompletableFuture<>();
            Optional<GenerationMetadata> found = generations.stream().filter(g -> g.getId().equals(id)).findFirst();
            if (found.isPresent()) {
                result.complete(found.get());
            } else {
                result.completeExceptionally(new IllegalStateException("No generation " + id));
            }
            return result;
        }
    }

    /** A change of one table in one stream of a generation; only what the worker reads of it. */
    private static final class FakeChange implements RawChange {
        final TableName table;
        final long millis;
        private final ChangeId id;

        FakeChange(TableName table, GenerationMetadata generation, int streamIndex, long millis) {
            this.table = table;
            this.millis = millis;
            StreamId stream = new ArrayList<>(generation.getStreams()).get(streamIndex);
            this.id = new ChangeId(stream, new ChangeTime(timeUuid(millis)));
        }

        @Override
        public ChangeId getId() {
            return id;
        }

        @Override
        public boolean isEndOfBatch() {
            return true;
        }

        @Override
        public ChangeSchema getSchema() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object getAsObject(ChangeSchema.ColumnDefinition c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Cell getCell(ChangeSchema.ColumnDefinition c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isNull(ChangeSchema.ColumnDefinition c) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer getAsUnsafeBytes(ChangeSchema.ColumnDefinition columnDefinition) {
            throw new UnsupportedOperationException();
        }

        // A version 1 UUID in the middle of the millisecond, as TimeUUID.middleOf builds it.
        private static UUID timeUuid(long millis) {
            long time = millis * 10_000L + 0x01B21DD213814000L + 5_000L;
            long msb = ((time & 0xFFFFFFFFL) << 32) | ((time & 0xFFFF00000000L) >>> 16)
                    | ((time & 0x0FFF000000000000L) >>> 48) | 0x1000L;
            return new UUID(msb, 0L);
        }
    }

    /** Reads the changes of the task's table and streams in the task's window, after its cursor. */
    private static final class ChangesWorkerCQL implements WorkerCQL {
        private final List<FakeChange> changes;

        ChangesWorkerCQL(List<FakeChange> changes) {
            this.changes = changes;
        }

        @Override
        public void prepare(Set<TableName> tables) {
        }

        @Override
        public CompletableFuture<Reader> createReader(Task task) {
            long start = task.state.getWindowStartTimestamp().toDate().getTime();
            long end = task.state.getWindowEndTimestamp().toDate().getTime();
            Optional<ChangeId> cursor = task.state.getLastConsumedChangeId();
            Iterator<RawChange> found = changes.stream()
                    .filter(change -> change.table.equals(task.id.getTable())
                            && task.streams.contains(change.getId().getStreamId())
                            && change.millis >= start && change.millis < end
                            && (!cursor.isPresent() || change.getId().compareTo(cursor.get()) > 0))
                    .sorted(Comparator.comparing(FakeChange::getId))
                    .map(change -> (RawChange) change)
                    .iterator();
            return CompletableFuture.completedFuture(() -> CompletableFuture.completedFuture(
                    found.hasNext() ? Optional.of(found.next()) : Optional.empty()));
        }

        @Override
        public CompletableFuture<Optional<Long>> fetchTableTTL(TableName tableName) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }

    private static final class PendingWorkerCQL implements WorkerCQL {
        @Override
        public void prepare(Set<TableName> tables) {
        }

        @Override
        public CompletableFuture<Reader> createReader(Task task) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<Optional<Long>> fetchTableTTL(TableName tableName) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }
}
