package com.scylladb.cdc.transport;

import com.google.common.base.Preconditions;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.master.GenerationMetadata;
import org.awaitility.core.ConditionFactory;

import java.time.temporal.ChronoUnit;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class MockMasterTransport implements MasterTransport {
    private volatile Timestamp currentFullyConsumedTimestamp = new Timestamp(new Date(0));
    private volatile Optional<GenerationId> currentGenerationId = Optional.empty();
    private final Map<TableName, Optional<GenerationId>> tableGenerationIds = new ConcurrentHashMap<>();
    private final List<Map<TaskId, SortedSet<StreamId>>> configureWorkersInvocations = Collections.synchronizedList(new ArrayList<>());

    // Track configureWorkers invocations per table
    private final Map<TableName, List<Map<TaskId, SortedSet<StreamId>>>> configureWorkersPerTableInvocations =
            new ConcurrentHashMap<>();

    // Superseded tasks of each configureWorkers call that passed them, in call order
    private final List<Set<TaskId>> supersededInvocations = Collections.synchronizedList(new ArrayList<>());
    private final Map<TableName, List<Set<TaskId>>> supersededPerTableInvocations = new ConcurrentHashMap<>();

    private final AtomicInteger areTasksFullyConsumedUntilCount = new AtomicInteger(0);
    private final List<Map.Entry<Set<TaskId>, Timestamp>> areTasksFullyConsumedUntilInvocations =
            Collections.synchronizedList(new ArrayList<>());

    // Overrides currentFullyConsumedTimestamp for the tasks of a table.
    private final Map<TableName, Timestamp> tableFullyConsumedTimestamps = new ConcurrentHashMap<>();

    private final AtomicInteger stopWorkersCount = new AtomicInteger(0);

    private volatile boolean supportsPerTableVnodeTasks = false;

    // As in the real backends, an empty set of tasks is fully consumed.
    private volatile boolean emptyTaskSetsFullyConsumed = true;

    public void setCurrentFullyConsumedTimestamp(Timestamp newTimestamp) {
        currentFullyConsumedTimestamp = Preconditions.checkNotNull(newTimestamp);
    }

    public void setTableFullyConsumedTimestamp(TableName tableName, Timestamp timestamp) {
        tableFullyConsumedTimestamps.put(tableName, Preconditions.checkNotNull(timestamp));
    }

    public void setSupportsPerTableVnodeTasks(boolean supportsPerTableVnodeTasks) {
        this.supportsPerTableVnodeTasks = supportsPerTableVnodeTasks;
    }

    // When false, an empty set of tasks is consumed up to the current fully consumed timestamp.
    public void setEmptyTaskSetsFullyConsumed(boolean emptyTaskSetsFullyConsumed) {
        this.emptyTaskSetsFullyConsumed = emptyTaskSetsFullyConsumed;
    }

    public List<Map.Entry<Set<TaskId>, Timestamp>> getAreTasksFullyConsumedUntilInvocations() {
        synchronized (areTasksFullyConsumedUntilInvocations) {
            return new ArrayList<>(areTasksFullyConsumedUntilInvocations);
        }
    }

    public void setGenerationFullyConsumed(GenerationMetadata generation) {
        Preconditions.checkNotNull(generation);

        // Set currentFullyConsumedTimestamp well past generation end.
        currentFullyConsumedTimestamp = generation.getEnd().get().plus(1, ChronoUnit.MINUTES);
    }

    public void setCurrentGenerationId(Optional<GenerationId> newGenerationId) {
        currentGenerationId = Preconditions.checkNotNull(newGenerationId);
    }

    public void setCurrentGenerationId(TableName tableName, Optional<GenerationId> generationId) {
        tableGenerationIds.put(tableName, generationId);
    }

    public Map<TaskId, SortedSet<StreamId>> getConfigureWorkersInvocation(int index) {
        if (index >= configureWorkersInvocations.size()) {
            return null;
        }
        return configureWorkersInvocations.get(index);
    }

    public Map<TaskId, SortedSet<StreamId>> getConfigureWorkersInvocation(TableName tableName, int index) {
        List<Map<TaskId, SortedSet<StreamId>>> tableInvocations = configureWorkersPerTableInvocations.get(tableName);
        if (tableInvocations == null || index >= tableInvocations.size()) {
            return null;
        }
        return tableInvocations.get(index);
    }

    public int getConfigureWorkersInvocationsCount() {
        return configureWorkersInvocations.size();
    }

    public int getConfigureWorkersInvocationsCount(TableName tableName) {
        List<Map<TaskId, SortedSet<StreamId>>> tableInvocations = configureWorkersPerTableInvocations.get(tableName);
        return tableInvocations != null ? tableInvocations.size() : 0;
    }

    public Set<TaskId> getSupersededTasks(int index) {
        return index < supersededInvocations.size() ? supersededInvocations.get(index) : null;
    }

    public Set<TaskId> getSupersededTasks(TableName tableName, int index) {
        List<Set<TaskId>> tableInvocations = supersededPerTableInvocations.get(tableName);
        return tableInvocations != null && index < tableInvocations.size() ? tableInvocations.get(index) : null;
    }

    public int getAreTasksFullyConsumedUntilCount() {
        return areTasksFullyConsumedUntilCount.get();
    }

    public int getStopWorkersCount() {
        return stopWorkersCount.get();
    }

    public ConfigureWorkersTracker tracker(ConditionFactory await) {
        return new ConfigureWorkersTracker(this, await);
    }

    @Override
    public Optional<GenerationId> getCurrentGenerationId() {
        return currentGenerationId;
    }

    @Override
    public boolean areTasksFullyConsumedUntil(Set<TaskId> tasks, Timestamp until) {
        areTasksFullyConsumedUntilInvocations.add(new AbstractMap.SimpleImmutableEntry<>(new HashSet<>(tasks), until));
        areTasksFullyConsumedUntilCount.incrementAndGet();
        if (tasks.isEmpty() && !emptyTaskSetsFullyConsumed) {
            return until.compareTo(currentFullyConsumedTimestamp) < 0;
        }
        return tasks.stream().allMatch(task -> until.compareTo(
                tableFullyConsumedTimestamps.getOrDefault(task.getTable(), currentFullyConsumedTimestamp)) < 0);
    }

    @Override
    public void configureWorkers(GroupedTasks workerTasks) throws InterruptedException {
        configureWorkersInvocations.add(workerTasks.getTasks());
    }

    @Override
    public void configureWorkers(GroupedTasks workerTasks, Set<TaskId> superseded) throws InterruptedException {
        supersededInvocations.add(superseded);
        configureWorkers(workerTasks);
    }

    @Override
    public Optional<GenerationId> getCurrentGenerationId(TableName tableName) {
        return tableGenerationIds.getOrDefault(tableName, Optional.empty());
    }

    @Override
    public void configureWorkers(TableName tableName, GroupedTasks workerTasks)
            throws InterruptedException {
        // Add to general invocations list
        configureWorkersInvocations.add(workerTasks.getTasks());

        // Add to per-table invocations map
        configureWorkersPerTableInvocations.computeIfAbsent(tableName,
                t -> Collections.synchronizedList(new ArrayList<>()))
                .add(workerTasks.getTasks());

        // Update the current generation ID for this table
        GenerationId genId = workerTasks.getGenerationId();
        tableGenerationIds.put(tableName, Optional.of(genId));
    }

    @Override
    public void configureWorkers(TableName tableName, GroupedTasks workerTasks, Set<TaskId> superseded)
            throws InterruptedException {
        supersededPerTableInvocations.computeIfAbsent(tableName,
                t -> Collections.synchronizedList(new ArrayList<>()))
                .add(superseded);
        configureWorkers(tableName, workerTasks);
    }

    @Override
    public void stopWorkers() throws InterruptedException {
        stopWorkersCount.incrementAndGet();
    }

    @Override
    public boolean supportsPerTableVnodeTasks() {
        return supportsPerTableVnodeTasks;
    }

}
