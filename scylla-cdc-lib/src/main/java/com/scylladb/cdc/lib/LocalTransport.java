package com.scylladb.cdc.lib;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import com.google.common.base.Preconditions;
import com.google.common.flogger.FluentLogger;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.worker.TaskState;
import com.scylladb.cdc.model.worker.Worker;
import com.scylladb.cdc.model.worker.WorkerConfiguration;
import com.scylladb.cdc.transport.GroupedTasks;
import com.scylladb.cdc.transport.MasterTransport;
import com.scylladb.cdc.transport.TaskAbortedException;
import com.scylladb.cdc.transport.WorkerTransport;

class LocalTransport implements MasterTransport, WorkerTransport {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();

    private final WorkerConfiguration.Builder workerConfigurationBuilder;
    private final Supplier<ScheduledExecutorService> executorServiceSupplier;
    private final TaskStateBackend backend;

    private Optional<GenerationId> currentGenerationId;

    private WorkerHandle currentWorker;

    // Track generation IDs by table for tablet mode
    private final Map<TableName, GenerationId> currentGenerationByTable = new ConcurrentHashMap<>();

    public LocalTransport(WorkerConfiguration.Builder workerConfigurationBuilder,
                          Supplier<ScheduledExecutorService> executorServiceSupplier) {
        this(workerConfigurationBuilder, executorServiceSupplier, new InProcessTaskStateBackend());
    }

    public LocalTransport(WorkerConfiguration.Builder workerConfigurationBuilder,
                          Supplier<ScheduledExecutorService> executorServiceSupplier,
                          TaskStateBackend backend) {
        this.workerConfigurationBuilder = Preconditions.checkNotNull(workerConfigurationBuilder);
        this.executorServiceSupplier = Preconditions.checkNotNull(executorServiceSupplier);
        this.backend = Preconditions.checkNotNull(backend);
        this.currentGenerationId = backend.loadGenerationId();
    }

    @Override
    public Optional<GenerationId> getCurrentGenerationId() {
        return currentGenerationId;
    }

    @Override
    public Optional<GenerationId> getCurrentGenerationId(TableName tableName) {
        GenerationId generationId = currentGenerationByTable.get(tableName);
        if (generationId != null) {
            return Optional.of(generationId);
        }
        // Fall back to persisted generation ID from a previous run (before configureWorkers
        // has populated currentGenerationByTable for this table in the current run).
        return backend.loadGenerationId(tableName);
    }

    @Override
    public boolean areTasksFullyConsumedUntil(Set<TaskId> tasks, Timestamp until) {
        return backend.areTasksFullyConsumedUntil(tasks, until);
    }

    @Override
    public void configureWorkers(GroupedTasks workerTasks) throws InterruptedException {
        configureWorkers(workerTasks, Collections.emptySet());
    }

    @Override
    public synchronized void configureWorkers(GroupedTasks workerTasks, Set<TaskId> superseded)
            throws InterruptedException {
        Map<TaskId, SortedSet<StreamId>> tasks = workerTasks.getTasks();

        // Active tasks are known only in this process; after a restart the master supplies superseded.
        Set<TaskId> toDelete = new HashSet<>(backend.getActiveTasks());
        toDelete.addAll(superseded);
        toDelete.removeAll(tasks.keySet());

        // Save before deleting: a stored generation without its checkpoints is re-read from its start.
        GenerationId generationId = workerTasks.getGenerationId();
        if (generationId != null) {
            backend.saveGenerationId(generationId);
        }
        currentGenerationId = Optional.ofNullable(generationId);

        // Stopped first, so no old task can write its checkpoint back after the delete.
        stopCurrentWorker();
        deleteSupersededTasks(toDelete, generationId);

        startNewWorker(workerTasks);
    }

    @Override
    public void configureWorkers(TableName tableName, GroupedTasks workerTasks)
            throws InterruptedException {
        configureWorkers(tableName, workerTasks, Collections.emptySet());
    }

    @Override
    public synchronized void configureWorkers(TableName tableName, GroupedTasks workerTasks,
                                              Set<TaskId> superseded) throws InterruptedException {
        Map<TaskId, SortedSet<StreamId>> tasks = workerTasks.getTasks();

        // Active tasks are known only in this process; after a restart the master supplies superseded.
        Set<TaskId> toDelete = new HashSet<>(superseded);
        for (TaskId taskId : backend.getActiveTasks()) {
            if (taskId.getTable().equals(tableName)) {
                toDelete.add(taskId);
            }
        }
        toDelete.removeAll(tasks.keySet());

        // Save before deleting: a stored generation without its checkpoints is re-read from its start.
        GenerationId generationId = workerTasks.getGenerationId();
        backend.saveGenerationId(tableName, generationId);
        currentGenerationByTable.put(tableName, generationId);
        deleteSupersededTasks(toDelete, generationId);

        if (currentWorker == null) {
            // No worker exists, start a new one
            startNewWorker(workerTasks);
        } else {
            if (!tasks.isEmpty()) {
                try {
                    currentWorker.worker.addTasks(workerTasks);
                } catch (ExecutionException e) {
                    stopCurrentWorkerAfterFailure(e);
                    throw new RuntimeException("Error adding tasks", e);
                } catch (RuntimeException | Error e) {
                    stopCurrentWorkerAfterFailure(e);
                    throw e;
                } catch (InterruptedException e) {
                    stopCurrentWorkerAfterInterruption();
                    throw e;
                }
            } else {
                logEmptyTaskGroup(workerTasks);
            }
        }
    }

    @Override
    public synchronized void stopWorkers() throws InterruptedException {
        stopCurrentWorker();
    }

    @Override
    public boolean supportsPerTableVnodeTasks() {
        return true;
    }

    // Best-effort: once the new generation is saved these rows are never read again, so a failure
    // only leaves them behind and must not stop consumption.
    private void deleteSupersededTasks(Set<TaskId> tasks, GenerationId newGeneration) {
        if (tasks.isEmpty()) {
            return;
        }
        try {
            backend.deleteTasks(tasks);
        } catch (RuntimeException e) {
            Set<TableName> tables = tasks.stream().map(TaskId::getTable).collect(Collectors.toSet());
            logger.atWarning().withCause(e).log("Could not delete the checkpoints of %d tasks of tables %s "
                    + "superseded by generation %s. They are never read again and can be deleted from the "
                    + "state store.", tasks.size(), tables, newGeneration);
        }
    }

    private void startNewWorker(GroupedTasks workerTasks) throws InterruptedException {
        if (workerTasks.getTasks().isEmpty()) {
            logEmptyTaskGroup(workerTasks);
            return;
        }

        ScheduledExecutorService executor = Preconditions.checkNotNull(
                executorServiceSupplier.get(), "Worker executor cannot be null");
        Worker worker;
        try {
            WorkerConfiguration workerConfiguration = workerConfigurationBuilder
                    .withTransport(this)
                    .withExecutorService(executor)
                    .build();
            worker = new Worker(workerConfiguration);
        } catch (RuntimeException | Error e) {
            executor.shutdownNow();
            throw e;
        }

        WorkerHandle workerHandle = new WorkerHandle(worker, executor);
        try {
            worker.addTasks(workerTasks);
            currentWorker = workerHandle;
        } catch (ExecutionException e) {
            stopWorkerAfterFailure(workerHandle, e);
            throw new RuntimeException("Error starting worker", e);
        } catch (RuntimeException | Error e) {
            stopWorkerAfterFailure(workerHandle, e);
            throw e;
        } catch (InterruptedException e) {
            stopWorkerAfterInterruption(workerHandle);
            throw e;
        }
    }

    private static void logEmptyTaskGroup(GroupedTasks workerTasks) {
        logger.atSevere().log(String.format("Worker was given an empty set of tasks to run (Generation %s). " +
                "Check the integrity of your cluster and system CDC tables. (For vnodes model check " +
                "cdc_streams_descriptions_v2 and cdc_generation_timestamp within system_distributed " +
                "keyspace. For tablets check cdc_timestamps and cdc_streams within system keyspace).",
                workerTasks.getGenerationId()));
    }

    @Override
    public Map<TaskId, TaskState> getTaskStates(Set<TaskId> tasks) {
        return backend.getTaskStates(tasks);
    }

    @Override
    public Map<TaskId, TaskState> getTaskStatesForMigration(Set<TaskId> tasks) {
        return backend.getTaskStates(tasks);
    }

    @Override
    public void completeTaskStateMigration(Set<TaskId> legacyTasks) {
        // LocalTransport receives the complete table assignment from the tablet master. The
        // default stateless coordinator therefore reaches completion only after this worker has
        // persisted every replacement in the authoritative coordination group. Worker handles a
        // deletion failure without interrupting consumption and retries it on the next start.
        backend.deleteTasks(legacyTasks);
    }

    @Override
    public void setState(TaskId task, TaskState newState) {
        backend.setState(task, newState);
    }

    @Override
    public void updateState(TaskId task, TaskState newState) {
        if (!backend.replaceState(task, newState)) {
            throw new TaskAbortedException("Cannot update state for non-existent task: " + task);
        }
    }

    @Override
    public void moveStateToNextWindow(TaskId task, TaskState newState) {
        if (!backend.replaceState(task, newState)) {
            throw new TaskAbortedException("Cannot update state for non-existent task: " + task);
        }
    }

    private void stopCurrentWorker() throws InterruptedException {
        WorkerHandle workerToStop = currentWorker;
        currentWorker = null;
        if (workerToStop != null) {
            stopWorker(workerToStop);
        }
    }

    private void stopCurrentWorkerAfterFailure(Throwable failure)
            throws InterruptedException {
        WorkerHandle workerToStop = currentWorker;
        currentWorker = null;
        if (workerToStop != null) {
            stopWorkerAfterFailure(workerToStop, failure);
        }
    }

    private void stopCurrentWorkerAfterInterruption() {
        WorkerHandle workerToStop = currentWorker;
        currentWorker = null;
        if (workerToStop != null) {
            stopWorkerAfterInterruption(workerToStop);
        }
    }

    private static void stopWorkerAfterFailure(WorkerHandle workerHandle, Throwable failure)
            throws InterruptedException {
        try {
            stopWorker(workerHandle);
        } catch (InterruptedException e) {
            e.addSuppressed(failure);
            throw e;
        }
    }

    private static void stopWorkerAfterInterruption(WorkerHandle workerHandle) {
        workerHandle.worker.stop();
        workerHandle.executor.shutdownNow();
    }

    private static void stopWorker(WorkerHandle workerHandle) throws InterruptedException {
        workerHandle.worker.stop();
        try {
            while (!workerHandle.executor.awaitTermination(Long.MAX_VALUE,
                    TimeUnit.NANOSECONDS)) {
                // Keep waiting until every worker action has stopped.
            }
        } catch (InterruptedException e) {
            workerHandle.executor.shutdownNow();
            throw e;
        }
    }

    public synchronized void stop() throws InterruptedException {
        stopCurrentWorker();
    }

    public synchronized boolean isReadyToStart() {
        return currentWorker == null;
    }

    private static final class WorkerHandle {
        private final Worker worker;
        private final ScheduledExecutorService executor;

        private WorkerHandle(Worker worker, ScheduledExecutorService executor) {
            this.worker = worker;
            this.executor = executor;
        }
    }
}
