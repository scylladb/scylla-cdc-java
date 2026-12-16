package com.scylladb.cdc.model.master;

import com.google.common.flogger.FluentLogger;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.transport.CoordinationGroup;
import com.scylladb.cdc.transport.CoordinationNamespaces;
import com.scylladb.cdc.transport.GroupedTasks;

import java.util.*;
import java.util.concurrent.ExecutionException;

/**
 * Controller for CDC logic of a single table in tablet-based model.
 */
public class TableCDCController {

    private static final FluentLogger logger = FluentLogger.forEnclosingClass();

    private final TableName table;
    private final MasterConfiguration masterConfiguration;
    private GenerationMetadata currentGeneration;
    private GroupedTasks tasks;

    public TableCDCController(TableName table, MasterConfiguration masterConfiguration) {
        this.table = table;
        this.masterConfiguration = masterConfiguration;
        this.tasks = null;
    }

    private static GenerationId getGenerationId(TableName table, MasterConfiguration masterConfiguration,
                                                Optional<GenerationId> storedGenerationId) {
        // If we already have a current generation stored in the transport state, return it, and
        // otherwise fetch the first generation.
        if (storedGenerationId.isPresent()) {
            return storedGenerationId.get();
        }
        return masterConfiguration.cql.fetchFirstTableGenerationId(table).join();
    }

    public void initCurrentGeneration() throws InterruptedException, ExecutionException {
        // Initialize the current generation metadata for this table.
        Optional<GenerationId> storedGenerationId = masterConfiguration.transport.getCurrentGenerationId(table);
        GenerationId generationId = getGenerationId(table, masterConfiguration, storedGenerationId);
        GroupedTasks storedTasks = loadGeneration(generationId);

        while (generationDone()) {
            advanceToNextGeneration();
        }

        Set<TaskId> superseded = Collections.emptySet();
        if (storedGenerationId.isPresent() && !currentGeneration.getId().equals(generationId)) {
            superseded = new HashSet<>(storedTasks.getTaskIds());
            // The checkpoint of a generation consumed before tablet streams got one task each.
            superseded.add(TaskId.legacyTabletTask(generationId, table));
        }
        configureWorkers(superseded);
    }

    /**
     * Like {@link #initCurrentGeneration()}, but starts at {@code generationId} rather than at the
     * generation the transport stored for the table, which can be a vnode generation of a table
     * migrated from vnodes, and passes {@code superseded} to the first configure. Configures nothing
     * and returns {@code false} if it comes to an unexpired stream set without streams.
     */
    boolean initCurrentGeneration(GenerationId generationId, Set<TaskId> superseded)
            throws InterruptedException, ExecutionException {
        loadGeneration(generationId);
        while (true) {
            if (currentGeneration.getStreams().isEmpty()
                    && !(currentGeneration.isClosed() && generationTTLExpired())) {
                return false;
            }
            if (!generationDone()) {
                configureWorkers(superseded);
                return true;
            }
            advanceToNextGeneration();
        }
    }

    private GroupedTasks loadGeneration(GenerationId generationId) throws InterruptedException, ExecutionException {
        this.currentGeneration = masterConfiguration.cql.fetchTableGenerationMetadata(table, generationId).get();
        this.tasks = createTasks(currentGeneration, table);
        logger.atInfo().log("Initialized current generation for table %s with ID %s.", table, generationId);
        return tasks;
    }

    public void advanceToNextGeneration() throws InterruptedException, ExecutionException {
        Optional<GenerationId> nextGenId = currentGeneration.getNextGenerationId();
        if (!nextGenId.isPresent()) {
            throw new IllegalStateException("No next generation available for table: " + table);
        }

        this.currentGeneration = masterConfiguration.cql.fetchTableGenerationMetadata(table, nextGenId.get()).get();
        this.tasks = createTasks(currentGeneration, table);
        logger.atInfo().log("Master found a new generation for table %s with ID %s.", table, nextGenId.get());
    }

    static GroupedTasks createTasks(GenerationMetadata generation, TableName table) {
        SortedSet<StreamId> streams = generation.getStreams();
        Map<TaskId, SortedSet<StreamId>> taskMap = new HashMap<>();
        int taskIndex = 0;
        for (StreamId s : streams) {
            // Tablet stream IDs always encode vnode index 0 because vnodes do not exist in the
            // tablet replication model. Scylla treats a generation timestamp's stream set as
            // immutable; membership changes create a new generation. Use the stream's stable
            // position in that sorted set so each tablet can be consumed independently.
            TaskId taskId = TaskId.forTabletStream(generation.getId(), taskIndex++, table);
            taskMap.put(taskId, new TreeSet<>(Collections.singleton(s)));
        }
        if (taskMap.isEmpty()) {
            return new GroupedTasks(taskMap, generation);
        }

        TaskId legacyTask = TaskId.legacyTabletTask(generation.getId(), table);
        CoordinationGroup<TaskId, TaskId> migration = new CoordinationGroup<>(
                CoordinationNamespaces.TABLET_TASK_STATE_MIGRATION,
                legacyTask,
                taskMap.keySet());
        return new GroupedTasks(taskMap, generation, Collections.singleton(migration));
    }

    /**
     * Checks if the generation TTL has expired for this table.
     * If TTL has expired, changes from this generation are no longer visible.
     *
     * @return true if the TTL has expired, false otherwise
     * @throws ExecutionException if there's an error fetching TTL value
     * @throws InterruptedException if the operation is interrupted
     */
    private boolean generationTTLExpired() throws ExecutionException, InterruptedException {
        Date now = Date.from(masterConfiguration.clock.instant());

        // Get the TTL for this table
        Optional<Long> ttl = masterConfiguration.cql.fetchTableTTL(table).exceptionally(ex -> {
            logger.atSevere().withCause(ex).log("Error while fetching TTL value for table %s.%s",
                    table.keyspace, table.name);
            return Optional.empty();
        }).get();

        // If no TTL, then changes never expire
        if (!ttl.isPresent()) {
            return false;
        }

        Date lastVisibleChanges = new Date(now.getTime() - 1000L * ttl.get());
        return lastVisibleChanges.after(currentGeneration.getEnd().get().toDate());
    }

    /**
     * Checks if the current generation is done (closed and all tasks are fully consumed).
     *
     * @return true if the current generation is done, false otherwise
     */
    public boolean generationDone() throws InterruptedException, ExecutionException {
        if (!currentGeneration.isClosed()) {
            return false;
        }

        if (generationTTLExpired()) {
            return true;
        }

        // Otherwise check if all tasks are completed
        return masterConfiguration.transport.areTasksFullyConsumedUntil(tasks.getTasks().keySet(), currentGeneration.getEnd().get());
    }

    /**
     * Refreshes the end timestamp of the current generation
     *
     * @return true if end timestamp was refreshed, false otherwise
     */
    public boolean refreshEnd() throws InterruptedException, ExecutionException {
        if (currentGeneration.isClosed()) {
            return false;
        }

        Optional<Timestamp> endTimestamp = masterConfiguration.cql.fetchTableGenerationEnd(this.table, currentGeneration.getId()).get();
        if (endTimestamp.isPresent()) {
            Timestamp end = endTimestamp.get();
            currentGeneration = currentGeneration.withEnd(end);
            logger.atFine().log("Updated end timestamp for table %s generation %s to %s",
                    table, currentGeneration.getId(), end);
            return true;
        }
        return false;
    }

    /**
     * Configures workers for the current generation tasks.
     *
     * @throws InterruptedException
     */
    public void configureWorkers() throws InterruptedException {
        configureWorkers(Collections.emptySet());
    }

    private void configureWorkers(Set<TaskId> superseded) throws InterruptedException {
        logger.atFine().log("Configuring workers for table %s: %s",
                table, currentGeneration.getId());
        tasks.getTasks().forEach((task, streams) -> logger.atFine().log("Created Task: %s with streams: %s", task, streams));

        masterConfiguration.transport.configureWorkers(this.table, tasks, superseded);
    }

    public void runMasterStep() throws InterruptedException, ExecutionException {
        refreshEnd();

        if (generationDone()) {
            advanceToNextGeneration();
            configureWorkers();
        }
    }
}
