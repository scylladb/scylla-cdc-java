package com.scylladb.cdc.model.master;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.base.Preconditions;
import com.google.common.flogger.FluentLogger;
import com.scylladb.cdc.cql.MasterCQL;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.transport.MasterTransport;

public final class Master {
    private static final FluentLogger logger = FluentLogger.forEnclosingClass();

    private final MasterConfiguration masterConfiguration;

    // Never reset: what the node-local system.cdc_timestamps shows can lag behind on another node.
    private boolean perTableModelRequired = false;
    private final Map<TableName, SortedSet<Timestamp>> listedSoFar = new HashMap<>();

    public Master(MasterConfiguration masterConfiguration) {
        this.masterConfiguration = Preconditions.checkNotNull(masterConfiguration);
    }

    public void run() {
        // Until the master thread is interrupted, continuously run fetching
        // the new generations. In case of exception (for example
        // CQL query error), infinitely retry the master routine from
        // the beginning, upon waiting with a fixed backoff time.
        while (!Thread.interrupted()) {
            try {
                runUntilException();
            } catch (Exception ex) {
                logger.atSevere().withCause(ex).log("Got an Exception inside Master. " +
                        "Will attempt to retry after a back-off time.");
            }
            // Retry backoff
            try {
                Thread.sleep(masterConfiguration.sleepAfterExceptionMs);
            } catch (InterruptedException e) {
                // Interruptions are expected.
                Thread.currentThread().interrupt();
            }
        }
    }

    private static boolean isTabletsBased(MasterConfiguration masterConfiguration) {
        boolean tabletsBased = false;
        boolean first = true;
        for (TableName table : masterConfiguration.tables) {
            boolean usesTablets = masterConfiguration.cql.usesTablets(table);
            if (first) {
                tabletsBased = usesTablets;
                first = false;
            } else {
                if (tabletsBased != usesTablets) {
                    throw new IllegalArgumentException(String.format(
                        "Mixed tablet configuration detected: table '%s' %s tablets, but other tables in the configuration %s tablets. " +
                        "All tables in the same CDC configuration must consistently use either tablet-based replication or vnodes-based.",
                        table, usesTablets ? "uses" : "does not use", tabletsBased ? "use" : "do not use"
                    ));
                }
            }
        }
        return tabletsBased;
    }

    // Returns the current CDC metadata model.
    private CDCMetadataModel getCurrentCDCMetadataModel() throws InterruptedException, ExecutionException {
        boolean perTableModelSupported = masterConfiguration.cql.supportsTableGenerationTimestamps()
                && masterConfiguration.transport.supportsPerTableVnodeTasks();
        if (perTableModelSupported && (perTableModelRequired || requiresPerTableModel())) {
            perTableModelRequired = true;
            logger.atInfo().log("Using HybridCDCMetadataModel for CDC metadata model.");
            return new HybridCDCMetadataModel(masterConfiguration, listedSoFar);
        }
        if (isTabletsBased(masterConfiguration)) {
            logger.atFine().log("Using TabletBasedCDCMetadataModel for CDC metadata model.");
            return new TabletBasedCDCMetadataModel(masterConfiguration);
        } else {
            logger.atFine().log("Using GenerationBasedCDCMetadataModel for CDC metadata model.");
            return new GenerationBasedCDCMetadataModel(masterConfiguration, perTableModelSupported);
        }
    }

    // Whether some table cannot be read like all the others: from the vnode generations alone, or
    // from its tablet stream sets alone. Fails while a table of a tablets keyspace is not listed in
    // system.cdc_timestamps, as it may or may not have been migrated from vnodes.
    private boolean requiresPerTableModel() throws InterruptedException, ExecutionException {
        boolean anyTablets = false;
        boolean anyVnodes = false;
        boolean required = false;
        for (TableName table : masterConfiguration.tables) {
            if (masterConfiguration.cql.usesTablets(table)) {
                anyTablets = true;
                SortedSet<Timestamp> listed = listedSoFar.computeIfAbsent(table, t -> new TreeSet<>());
                listed.addAll(masterConfiguration.cql.fetchTableGenerationTimestamps(table).get());
                if (listed.isEmpty()) {
                    throw new IllegalStateException(String.format(
                            "Table %s uses tablets, but it is not listed in system.cdc_timestamps yet.", table));
                }
                required |= listed.first().equals(HybridTableController.EPOCH);
            } else {
                anyVnodes = true;
                // Read on its own before a restart.
                required |= masterConfiguration.transport.getCurrentGenerationId(table).isPresent();
            }
        }
        return required || (anyTablets && anyVnodes);
    }

    public Optional<Throwable> validate() {
        try {
            for (TableName table : masterConfiguration.tables) {
                Optional<Throwable> tableValidation = masterConfiguration.cql.validateTable(table).get();
                if (tableValidation.isPresent()) {
                    return tableValidation;
                }
            }
        } catch (InterruptedException | ExecutionException ex) {
            return Optional.of(ex);
        }
        return Optional.empty();
    }

    private void runUntilException() throws ExecutionException {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                getCurrentCDCMetadataModel().runMasterLoop();
                if (!Thread.currentThread().isInterrupted()) {
                    // Only the vnode model returns by itself, when one of its tables gets listed.
                    perTableModelRequired = true;
                }
            }
        } catch (InterruptedException e) {
            // Interruptions are expected.
            Thread.currentThread().interrupt();
        }
    }

}
