package com.scylladb.cdc.model.master;

import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Preconditions;
import com.google.common.flogger.FluentLogger;
import com.scylladb.cdc.cql.MasterCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.transport.GroupedTasks;

/**
 * Reads one table from the vnode generations for as long as its changes are there, then from its
 * tablet stream sets, so the table can be followed across a vnodes-to-tablets migration of its
 * keyspace independently of the other tables of the consumer.
 *
 * <p>The table's changes move to tablet streams at the switch timestamp: the timestamp that follows
 * the epoch in {@code system.cdc_timestamps}, or the first timestamp listed if the epoch is not.
 * Until then they are in the vnode generations, so the vnode generation in force for the table ends
 * at the earlier of the next vnode generation and the switch. The tablet stream sets start only
 * after the table's tasks of that vnode generation have consumed its changes up to the switch, as
 * at a generation change.
 */
final class HybridTableController {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();
    static final Timestamp EPOCH = new Timestamp(new Date(0));

    private final TableName table;
    private final MasterConfiguration masterConfiguration;

    // Every timestamp system.cdc_timestamps listed for the table so far, also in earlier runs of
    // the master loop. Nodes can disagree for a while, so what follows from it only moves forward.
    private final SortedSet<Timestamp> listedSoFar;
    private boolean epochSeen = false;
    private Optional<Timestamp> switchTimestamp = Optional.empty();

    // The vnode generation the table is read from, until the tablet controller exists. Null while
    // no vnode generation is known.
    private GenerationMetadata vnodeGeneration;
    private GroupedTasks vnodeTasks;

    private Optional<GenerationId> storedGenerationId = Optional.empty();
    private Set<TaskId> storedTasks = Collections.emptySet();
    private boolean configured = false;

    private TableCDCController tabletController;

    HybridTableController(TableName table, MasterConfiguration masterConfiguration, SortedSet<Timestamp> listedSoFar) {
        this.table = Preconditions.checkNotNull(table);
        this.masterConfiguration = Preconditions.checkNotNull(masterConfiguration);
        this.listedSoFar = Preconditions.checkNotNull(listedSoFar);
    }

    void start() throws InterruptedException, ExecutionException {
        if (mayBeListed(masterConfiguration.cql, table)) {
            observe(masterConfiguration.cql.fetchTableGenerationTimestamps(table).get());
        }

        Optional<GenerationId> storedForTable = masterConfiguration.transport.getCurrentGenerationId(table);
        if (storedForTable.isPresent() && isTabletStreamSet(listedSoFar, storedForTable.get())) {
            logger.atInfo().log("Table %s resumes from its tablet stream set %s.", table, storedForTable.get());
            tabletController = new TableCDCController(table, masterConfiguration);
            tabletController.initCurrentGeneration();
            return;
        }

        // Otherwise a stored generation is a vnode generation, the one stored for this table or the
        // one the vnode model stored for all tables, unless the node asked does not list it yet.
        storedGenerationId = storedForTable.isPresent()
                ? storedForTable : masterConfiguration.transport.getCurrentGenerationId();
        if (storedGenerationId.isPresent()) {
            loadVnodeGeneration(storedGenerationId.get());
            if (storedForTable.isPresent() && !isVnodeGeneration(vnodeGeneration)) {
                throw new IllegalStateException(String.format("Generation %s is stored for table %s, but it is "
                        + "neither a vnode generation nor listed in system.cdc_timestamps yet.",
                        storedForTable.get(), table));
            }
            storedTasks = vnodeTasks.getTaskIds();
        } else if (mayHaveVnodeChanges()) {
            loadFirstVnodeGeneration();
        }
        advance();
    }

    void runMasterStep() throws InterruptedException, ExecutionException {
        if (tabletController != null) {
            tabletController.runMasterStep();
            return;
        }
        if (!switchTimestamp.isPresent() && mayBeListed(masterConfiguration.cql, table)) {
            pollListing();
        }
        if (vnodeGeneration == null) {
            if (mayHaveVnodeChanges()) {
                loadFirstVnodeGeneration();
            }
        } else if (!vnodeGeneration.isClosed()) {
            Optional<Timestamp> end = masterConfiguration.cql.fetchGenerationEnd(vnodeGeneration.getId()).get();
            if (end.isPresent()) {
                vnodeGeneration = vnodeGeneration.withEnd(end.get());
            }
        }
        advance();
    }

    private void pollListing() throws InterruptedException {
        try {
            observe(masterConfiguration.cql.fetchTableGenerationTimestamps(table).get());
        } catch (ExecutionException e) {
            logger.atWarning().atMostEvery(5, TimeUnit.MINUTES).withCause(e).log(
                    "Could not fetch the CDC timestamps of table %s; reading it from the vnode "
                            + "generations meanwhile.", table);
        }
    }

    private void observe(SortedSet<Timestamp> listed) {
        listedSoFar.addAll(listed);
        if (listedSoFar.isEmpty()) {
            return;
        }
        Iterator<Timestamp> timestamps = listedSoFar.iterator();
        Timestamp first = timestamps.next();
        if (first.equals(EPOCH)) {
            epochSeen = true;
            if (!switchTimestamp.isPresent() && timestamps.hasNext()) {
                switchTimestamp = Optional.of(timestamps.next());
                logger.atInfo().log("Table %s switches from vnode generations to tablet streams at %s.",
                        table, switchTimestamp.get());
            }
        } else if (!switchTimestamp.isPresent()) {
            switchTimestamp = Optional.of(first);
            logger.atInfo().log("Table %s is read from tablet streams from %s.", table, first);
        }
    }

    private static boolean isTabletStreamSet(SortedSet<Timestamp> listed, GenerationId generationId) {
        Timestamp start = generationId.getGenerationStart();
        return !start.equals(EPOCH) && listed.contains(start);
    }

    // For a stored generation that is not listed: the vnode generations have its streams, or it
    // starts before the switch, before which no tablet stream set is listed.
    private boolean isVnodeGeneration(GenerationMetadata generation) {
        return !generation.getStreams().isEmpty() || (switchTimestamp.isPresent()
                && generation.getStart().compareTo(switchTimestamp.get()) < 0);
    }

    // Only tables of keyspaces that use tablets are listed in system.cdc_timestamps.
    static boolean mayBeListed(MasterCQL cql, TableName table) {
        try {
            return Boolean.TRUE.equals(cql.usesTablets(table));
        } catch (IllegalArgumentException e) {
            // The driver no longer knows the keyspace.
            return false;
        }
    }

    private void loadFirstVnodeGeneration() throws InterruptedException, ExecutionException {
        Optional<GenerationId> first = masterConfiguration.cql.fetchFirstGenerationId().get();
        if (first.isPresent()) {
            loadVnodeGeneration(first.get());
        }
    }

    private void loadVnodeGeneration(GenerationId id) throws InterruptedException, ExecutionException {
        vnodeGeneration = masterConfiguration.cql.fetchGenerationMetadata(id).get();
        vnodeTasks = GenerationBasedCDCMetadataModel.createTasks(vnodeGeneration, Collections.singleton(table));
    }

    // Listed without the epoch: none of the table's unexpired changes are in vnode generations.
    private boolean mayHaveVnodeChanges() {
        return epochSeen || !switchTimestamp.isPresent();
    }

    // Moves past the vnode generations the table is done with, and configures where it ends up.
    private void advance() throws InterruptedException, ExecutionException {
        if (switchTimestamp.isPresent() && (!mayHaveVnodeChanges() || vnodeGeneration == null)) {
            enterTabletStreams();
            return;
        }
        if (vnodeGeneration == null) {
            return;
        }
        boolean moved = false;
        while (vnodeGenerationDone()) {
            if (switchReached()) {
                enterTabletStreams();
                return;
            }
            loadVnodeGeneration(vnodeGeneration.getNextGenerationId().get());
            moved = true;
        }
        if (moved || !configured) {
            masterConfiguration.transport.configureWorkers(table, vnodeTasks, supersededBy(vnodeGeneration.getId()));
            configured = true;
            logger.atInfo().log("Table %s reads vnode generation %s.", table, vnodeGeneration.getId());
        }
    }

    // The end of the table's changes in the current vnode generation, if known.
    private Optional<Timestamp> vnodeEnd() {
        Optional<Timestamp> end = vnodeGeneration.getEnd();
        if (switchTimestamp.isPresent()
                && (!end.isPresent() || end.get().compareTo(switchTimestamp.get()) > 0)) {
            return switchTimestamp;
        }
        return end;
    }

    private boolean switchReached() {
        return switchTimestamp.isPresent() && vnodeEnd().equals(switchTimestamp);
    }

    private boolean vnodeGenerationDone() throws InterruptedException, ExecutionException {
        Optional<Timestamp> end = vnodeEnd();
        if (!end.isPresent()) {
            return false;
        }
        if (end.get().compareTo(vnodeGeneration.getStart()) <= 0) {
            return true;
        }
        if (ttlExpired(end.get())) {
            return true;
        }
        return masterConfiguration.transport.areTasksFullyConsumedUntil(vnodeTasks.getTaskIds(), end.get());
    }

    private boolean ttlExpired(Timestamp end) throws InterruptedException, ExecutionException {
        Optional<Long> ttl = masterConfiguration.cql.fetchTableTTL(table).exceptionally(ex -> {
            logger.atSevere().withCause(ex).log("Error while fetching TTL value for table %s.%s",
                    table.keyspace, table.name);
            return Optional.empty();
        }).get();
        if (!ttl.isPresent()) {
            return false;
        }
        Date now = Date.from(masterConfiguration.clock.instant());
        return new Date(now.getTime() - 1000L * ttl.get()).after(end.toDate());
    }

    private void enterTabletStreams() throws InterruptedException, ExecutionException {
        GenerationId first = new GenerationId(switchTimestamp.get());
        TableCDCController controller = new TableCDCController(table, masterConfiguration);
        if (!controller.initCurrentGeneration(first, supersededBy(first))) {
            // A node that has not caught up with the one that listed a set knows no streams of it.
            logger.atWarning().atMostEvery(1, TimeUnit.MINUTES).log(
                    "No streams found yet for a tablet stream set of table %s from %s on; will retry.",
                    table, first);
            return;
        }
        tabletController = controller;
        configured = true;
        vnodeGeneration = null;
        vnodeTasks = null;
        logger.atInfo().log("Table %s reads tablet streams from %s.", table, first);
    }

    // The tasks of the stored generation if the first configuration is of another generation.
    private Set<TaskId> supersededBy(GenerationId generationId) {
        if (configured || !storedGenerationId.isPresent() || storedGenerationId.get().equals(generationId)) {
            return Collections.emptySet();
        }
        return storedTasks;
    }
}
