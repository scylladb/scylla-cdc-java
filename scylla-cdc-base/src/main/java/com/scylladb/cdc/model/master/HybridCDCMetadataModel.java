package com.scylladb.cdc.model.master;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;

import com.google.common.base.Preconditions;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.Timestamp;

/**
 * Reads every table on its own, from the vnode generations or from its tablet stream sets,
 * whichever holds its changes. Used when the tables of one consumer are not all read from the
 * same kind of generations, for example while one of their keyspaces is migrated from vnodes to
 * tablets. Requires a transport that supports
 * {@link com.scylladb.cdc.transport.MasterTransport#supportsPerTableVnodeTasks()} and a CQL
 * implementation that supports
 * {@link com.scylladb.cdc.cql.MasterCQL#supportsTableGenerationTimestamps()}.
 */
public class HybridCDCMetadataModel implements CDCMetadataModel {
    private final MasterConfiguration masterConfiguration;
    private final List<HybridTableController> controllers = new ArrayList<>();

    public HybridCDCMetadataModel(MasterConfiguration masterConfiguration) {
        this(masterConfiguration, new HashMap<>());
    }

    /**
     * @param listedSoFar per table, every timestamp {@code system.cdc_timestamps} listed in
     *                    earlier runs; this model adds what it sees
     */
    HybridCDCMetadataModel(MasterConfiguration masterConfiguration,
                           Map<TableName, SortedSet<Timestamp>> listedSoFar) {
        this.masterConfiguration = Preconditions.checkNotNull(masterConfiguration);
        for (TableName table : masterConfiguration.tables) {
            controllers.add(new HybridTableController(table, masterConfiguration,
                    listedSoFar.computeIfAbsent(table, t -> new TreeSet<>())));
        }
    }

    @Override
    public void runMasterLoop() throws InterruptedException, ExecutionException {
        // Workers configured by a previous model, for all tables at once, are replaced table by table.
        masterConfiguration.transport.stopWorkers();

        for (HybridTableController controller : controllers) {
            controller.start();
        }

        while (!Thread.currentThread().isInterrupted()) {
            Thread.sleep(masterConfiguration.sleepBeforeGenerationDoneMs);
            for (HybridTableController controller : controllers) {
                controller.runMasterStep();
            }
        }
    }
}
