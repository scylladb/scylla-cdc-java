package com.scylladb.cdc.lib;

import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.worker.TaskState;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Pluggable storage backend for CDC consumer checkpoint state.
 *
 * <p>Implementations persist two kinds of state:
 * <ol>
 *   <li><b>Task states</b> — per-task read progress ({@link TaskState}). The worker reads these on
 *       startup to resume from the last checkpoint, and writes them after every consumed CDC change
 *       and on every time-window advancement. Implementations should be efficient for high-frequency
 *       writes.
 *   <li><b>Generation IDs</b> — the current CDC generation being processed (vnode-based and
 *       per-table for tablet-based CDC). The master reads these on startup so it can resume from the
 *       correct generation rather than re-scanning from the beginning.
 * </ol>
 *
 * <p><b>Thread safety:</b> All methods will be called concurrently from the master thread and one
 * or more worker threads. Implementations must be thread-safe.
 *
 * <p><b>Failure handling:</b> If a write fails, implementations should throw a
 * {@link RuntimeException}. The worker retries failed task checkpoint writes without an attempt
 * limit, using backoff between attempts. This includes writes whose result is uncertain.
 * Implementations must tolerate the same task state being saved more than once. If the process
 * restarts, the last successfully written checkpoint will be used, meaning some changes may be
 * re-delivered.
 *
 * <p><b>Default behaviour:</b> When no store is configured (i.e.
 * {@link CDCConsumer.Builder#withStateStore} is not called), the consumer keeps state in-process
 * only via the original {@link java.util.concurrent.ConcurrentHashMap}-based codepath. All progress
 * is lost on process restart in this mode. Provide a persistent implementation backed by Redis, a
 * SQL database, or any other durable store to allow the consumer to resume from the last checkpoint
 * after a restart. An {@link InMemoryStateStore} may also be passed explicitly for testing.
 *
 * <p><b>Usage with {@link CDCConsumer}:</b>
 * <pre>{@code
 * CDCStateStore store = new MyPersistentStore(...);  // your own implementation
 *
 * try (CDCConsumer consumer = CDCConsumer.builder()
 *         .addContactPoint("scylla-node1")
 *         .addTable("my_keyspace", "my_table")
 *         .withConsumer(change -> { /* process change *\/ })
 *         .withStateStore(store)
 *         .build()) {
 *     consumer.start();
 * }
 * }</pre>
 *
 * @see InMemoryStateStore
 * @see TaskStateSerde
 */
public interface CDCStateStore {

    // -------------------------------------------------------------------------
    // Task state (checkpoint) operations
    // -------------------------------------------------------------------------

    /**
     * Loads previously saved task states for the given set of task IDs.
     *
     * <p>Called by the worker on startup to restore checkpoints. Only tasks that have a saved state
     * need to be returned — tasks absent from the returned map will start reading from the beginning
     * of their generation.
     *
     * <p>Implementations may return states for a subset of the requested tasks (e.g., on first
     * startup when no state has been saved yet).
     *
     * @param tasks the set of task IDs for which to load state
     * @return a map from task ID to saved state; may be empty but never null
     */
    Map<TaskId, TaskState> loadTaskStates(Set<TaskId> tasks);

    /**
     * Saves or replaces the state for a single task.
     *
     * <p>Called by the worker to initialize a new task's state before it starts processing, and
     * subsequently on every change consumed and every time-window advancement. This is on the hot
     * path — implementations should complete quickly.
     *
     * <p>For a given task, the library calls this method sequentially. If a call throws, the
     * library may retry it with the same state. After a call succeeds, an earlier call must not
     * change the state returned by {@link #loadTaskStates(Set)} for that task.
     *
     * @param task     the task ID whose state is being saved
     * @param state    the new state to persist
     */
    void saveTaskState(TaskId task, TaskState state);

    /**
     * Deletes saved states for tasks that are no longer active.
     *
     * <p>Called when the consumer moves to a new CDC generation, after the new generation ID is
     * saved, so a failed or interrupted switch never deletes the states of the generation that is
     * still saved. The tasks are the previous generation's tasks that ran in this process and, when
     * the consumer starts and finds the saved generation already consumed or expired, that
     * generation's tasks, including the legacy tablet task state an earlier library version may
     * have saved for it. During consumption, it is also called to delete a legacy tablet task state
     * once the per-stream states replacing it are saved. If this method throws, the failure is
     * logged and consumption continues. Implementations may silently ignore task IDs that have no
     * saved state.
     *
     * <p><b>Leftover states:</b> a failed delete, a crash between saving the generation and the
     * delete, an interrupted switch, and earlier library versions can leave states behind. A
     * consumer starting from the store never reads a task state whose
     * {@link TaskId#getGenerationId() generation} is older than the generation saved for its table
     * (tablet-based CDC) or the saved vnode-based generation. Such states can be deleted while no
     * consumer using this store is running. A running consumer can still read them, because after
     * a failed generation save it retries from the generation it was consuming.
     *
     * @param tasks the set of task IDs whose state should be deleted
     */
    void deleteTaskStates(Set<TaskId> tasks);

    // -------------------------------------------------------------------------
    // Generation tracking (vnode-based CDC)
    // -------------------------------------------------------------------------

    /**
     * Loads the current vnode-based CDC generation ID.
     *
     * <p>Called by the master on startup. If a generation ID is returned, the master resumes from
     * that generation rather than scanning from the very first generation. Returns empty if no
     * generation has been saved (first startup).
     *
     * @return the current generation ID, or empty if not saved
     */
    Optional<GenerationId> loadGenerationId();

    /**
     * Saves the current vnode-based CDC generation ID.
     *
     * <p>Called by the master when it transitions to a new generation.
     *
     * @param generationId the generation ID to persist
     */
    void saveGenerationId(GenerationId generationId);

    // -------------------------------------------------------------------------
    // Generation tracking (tablet-based CDC)
    // -------------------------------------------------------------------------

    /**
     * Loads the current CDC generation ID for a specific table (tablet-based CDC).
     *
     * <p>In tablet-based CDC mode, each table has its own independent generation progression.
     * The same holds when the consumer reads its tables each on its own, for example while a
     * keyspace is migrated from vnodes to tablets: the saved generation of a table can then also
     * be a vnode-based generation. Returns empty if no generation has been saved for this table.
     *
     * @param table the table for which to load the generation ID
     * @return the current generation ID for the table, or empty if not saved
     */
    Optional<GenerationId> loadGenerationId(TableName table);

    /**
     * Saves the current CDC generation ID for a specific table (tablet-based CDC).
     *
     * @param table        the table for which to save the generation ID
     * @param generationId the generation ID to persist
     */
    void saveGenerationId(TableName table, GenerationId generationId);

    /**
     * Checks whether all given tasks have progressed past the specified timestamp.
     *
     * <p>Called by the master to determine if a CDC generation is fully consumed before advancing
     * to the next one. The default implementation loads task states and checks each one, which
     * may result in multiple reads for large task sets.
     *
     * <p>Implementations backed by a SQL database or Redis may override this to issue a single
     * query (e.g., {@code COUNT(*) WHERE window_start <= timestamp}) for better performance.
     *
     * @param tasks the set of task IDs to check
     * @param until the timestamp boundary; all tasks must have {@code windowStart > until}
     * @return true if all tasks have progressed past {@code until}, false otherwise
     */
    default boolean areTasksFullyConsumedUntil(Set<TaskId> tasks, Timestamp until) {
        Map<TaskId, TaskState> states = loadTaskStates(tasks);
        for (TaskId id : tasks) {
            TaskState state = states.get(id);
            if (state == null || !state.hasPassed(until)) {
                return false;
            }
        }
        return true;
    }
}
