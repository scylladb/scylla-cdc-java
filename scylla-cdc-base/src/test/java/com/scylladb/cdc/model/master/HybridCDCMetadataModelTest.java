package com.scylladb.cdc.model.master;

import com.scylladb.cdc.cql.MockMasterCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.transport.ConfigureWorkersTracker;
import com.scylladb.cdc.transport.MockMasterTransport;
import org.awaitility.core.ConditionFactory;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static com.scylladb.cdc.model.master.MockGenerationMetadata.generationMetadataToTaskMap;
import static com.scylladb.cdc.model.master.MockGenerationMetadata.mockGenerationMetadata;
import static com.scylladb.cdc.model.master.MockGenerationMetadata.tabletGenerationMetadataToTaskMap;
import static org.awaitility.Awaitility.with;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Reading tables across a vnodes-to-tablets migration; timestamps are in minutes after the epoch. */
public class HybridCDCMetadataModelTest {
    private static final ConditionFactory AWAIT =
            with().pollInterval(1, TimeUnit.MILLISECONDS).await().atMost(3000, TimeUnit.MILLISECONDS);

    private static final Timestamp EPOCH = new Timestamp(new Date(0));
    private static final Timestamp T_S = minute(20);

    private static final TableName MIGRATED = new TableName("ks_migrated", "t");
    private static final TableName VNODES = new TableName("ks_vnodes", "t");
    private static final TableName NATIVE = new TableName("ks_tablets", "t");

    // Cluster-wide vnode generations. V2 starts after the migration ended but before T_s.
    private static final GenerationMetadata V1_OPEN = mockGenerationMetadata(minute(5), Optional.empty(), 4);
    private static final GenerationMetadata V1 = V1_OPEN.withEnd(minute(15));
    private static final GenerationMetadata V2_OPEN = mockGenerationMetadata(minute(15), Optional.empty(), 4);
    private static final GenerationMetadata V2 = V2_OPEN.withEnd(minute(30));
    private static final GenerationMetadata V3_OPEN = mockGenerationMetadata(minute(30), Optional.empty(), 4);
    // A vnode generation created after T_s, instead of V2.
    private static final GenerationMetadata V1_TO_40 = V1_OPEN.withEnd(minute(40));
    private static final GenerationMetadata V40_OPEN = mockGenerationMetadata(minute(40), Optional.empty(), 4);

    // Tablet stream sets of MIGRATED, from T_s.
    private static final GenerationMetadata S1_OPEN = mockGenerationMetadata(T_S, Optional.empty(), 4, 1);
    private static final GenerationMetadata S1 = S1_OPEN.withEnd(minute(40));
    private static final GenerationMetadata S2_OPEN = mockGenerationMetadata(minute(40), Optional.empty(), 3, 1);
    private static final GenerationMetadata S1_NO_STREAMS = mockGenerationMetadata(T_S, Optional.empty(), 4, 0);

    // The tablet stream set of NATIVE.
    private static final GenerationMetadata N1_OPEN = mockGenerationMetadata(minute(12), Optional.empty(), 2, 1);

    private final MockMasterTransport transport = new MockMasterTransport();
    private final MockMasterCQL cql = new MockMasterCQL();
    private final Map<TableName, List<GenerationMetadata>> tabletSets = new ConcurrentHashMap<>();
    private final ConfigureWorkersTracker tracker = transport.tracker(AWAIT);

    HybridCDCMetadataModelTest() {
        transport.setSupportsPerTableVnodeTasks(true);
        cql.setSupportsTableGenerationTimestamps(true);
        cql.setTableGenerationMetadatas(tabletSets);
    }

    // The migration ends while the consumer runs.
    @Test
    public void tableMigratedWhileRunningSwitchesAtTsAfterItsVnodeTasks() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        transport.setCurrentGenerationId(Optional.of(V1_OPEN.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            // Both keyspaces use vnodes: the vnode model reads both tables together.
            tracker.awaitConfigureWorkers(V1_OPEN, tables);
            assertEquals(0, transport.getStopWorkersCount());

            // The migration is finalized: MIGRATED is listed with the epoch only.
            cql.setUsesTablets(MIGRATED, true);
            cql.setTableTimestamps(MIGRATED, EPOCH);

            // Now configured per table, with the same vnode tasks: checkpoints carry over.
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));
            assertEquals(1, transport.getStopWorkersCount());
            assertEquals(Collections.emptySet(), transport.getSupersededTasks(MIGRATED, 0));

            // T_s is listed. MIGRATED's vnode tasks are not past it yet.
            tabletSets.put(MIGRATED, List.of(S1_OPEN));
            cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(19));
            awaitChecks(vnodeTasks(V1_OPEN, MIGRATED).keySet(), T_S, 10);
            tracker.checkNoAdditionalConfigureWorkers(MIGRATED);

            // Once they are, its tablet tasks start, at T_s.
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }

        tracker.checkNoAdditionalConfigureWorkers(VNODES);
        assertOnlyTableCheckedAgainst(T_S, vnodeTasks(V1_OPEN, MIGRATED).keySet());
    }

    // Only the epoch row for a while.
    @Test
    public void tableListedWithEpochOnlyKeepsFollowingVnodeGenerations() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH);

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));

            // A new vnode generation: both tables follow it once they consumed the first one.
            cql.setGenerationMetadatas(List.of(V1, V2_OPEN));
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(16));
            transport.setTableFullyConsumedTimestamp(VNODES, minute(16));
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V2_OPEN, VNODES));

            // And the master keeps looking for T_s.
            int polls = cql.getTableTimestampsFetchCount(MIGRATED);
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= polls + 10);
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        tracker.checkNoAdditionalConfigureWorkers(VNODES);
    }

    // A first start after the migration, from a start time (now - TTL) before T_s.
    @Test
    public void firstStartBeforeTsBeginsInVnodeGenerationInForce() {
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        // Start time 17: V1 has expired, V2 is in force.
        cql.setTablesTTL(Collections.singletonMap(MIGRATED, Optional.of(TimeUnit.MINUTES.toSeconds(15))));
        Clock minute32 = Clock.fixed(minute(32).toDate().toInstant(), ZoneOffset.UTC);

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED), minute32)) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2, MIGRATED));
            // V2 ends at T_s for this table, not at V3.
            awaitChecks(vnodeTasks(V2, MIGRATED).keySet(), T_S, 5);

            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        assertNoCheckAgainst(minute(30));
    }

    // A restart with progress saved before T_s, by this model or by the vnode model.
    @Test
    public void restartBeforeTsResumesFromGenerationStoredForTable() {
        transport.setCurrentGenerationId(MIGRATED, Optional.of(V2.getId()));
        restartBeforeTsResumesInVnodeGeneration();
    }

    @Test
    public void restartBeforeTsResumesFromGenerationStoredByVnodeModel() {
        transport.setCurrentGenerationId(Optional.of(V2.getId()));
        restartBeforeTsResumesInVnodeGeneration();
    }

    private void restartBeforeTsResumesInVnodeGeneration() {
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2, MIGRATED));
            assertEquals(Collections.emptySet(), transport.getSupersededTasks(MIGRATED, 0));

            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    @Test
    public void restartPastStoredVnodeGenerationSupersedesItsTasks() {
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        transport.setCurrentGenerationId(MIGRATED, Optional.of(V1.getId()));
        transport.setTableFullyConsumedTimestamp(MIGRATED, minute(16));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2, MIGRATED));
        }

        assertEquals(vnodeTasks(V1, MIGRATED).keySet(), transport.getSupersededTasks(MIGRATED, 0));
    }

    // A restart in the tablet streams while the epoch is still listed: no vnode generation again.
    @Test
    public void restartInTabletStreamsResumesThere() {
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S, minute(40));
        tabletSets.put(MIGRATED, List.of(S1, S2_OPEN));
        transport.setCurrentGenerationId(MIGRATED, Optional.of(S2_OPEN.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S2_OPEN, MIGRATED));
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        assertEquals(Collections.emptySet(), transport.getSupersededTasks(MIGRATED, 0));
    }

    // A master restart in the tablet streams while the next node asked lists only the epoch.
    @Test
    public void tabletStreamsSurviveMasterRestartWhileListingLags() {
        cql.setUnknownGenerationsEmpty(true);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));

            cql.setTableTimestamps(MIGRATED, EPOCH);
            cql.setShouldInjectFailure(true);
            AWAIT.until(() -> cql.getFailedFetchCount() > 5);
            cql.setShouldInjectFailure(false);

            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
            sleepMs(50);
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        assertEquals(Collections.emptySet(), transport.getSupersededTasks(MIGRATED, 2));
    }

    // A consumer restart while the node asked does not list the table yet: wait, do not guess.
    @Test
    public void restartWaitsUntilTableWithStoredGenerationIsListed() {
        cql.setUnknownGenerationsEmpty(true);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        transport.setCurrentGenerationId(MIGRATED, Optional.of(S1_OPEN.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED, VNODES))) {
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= 10);
            tracker.checkNoAdditionalConfigureWorkers(MIGRATED);

            cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
            sleepMs(50);
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    // A restart in a later tablet stream set that the node asked does not list yet.
    @Test
    public void restartInLaterTabletSetWaitsWhileOnlyEpochIsListed() {
        restartInLaterTabletSetWaitsForListing(true, EPOCH);
    }

    @Test
    public void restartInLaterTabletSetWaitsWhileItIsNotListed() {
        restartInLaterTabletSetWaitsForListing(true, EPOCH, T_S);
    }

    @Test
    public void restartInLaterTabletSetWaitsWhileItIsNotListedAndEpochIsDropped() {
        restartInLaterTabletSetWaitsForListing(false, T_S);
    }

    private void restartInLaterTabletSetWaitsForListing(boolean epochListed, Timestamp... lagging) {
        cql.setUnknownGenerationsEmpty(true);
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, lagging);
        tabletSets.put(MIGRATED, List.of(S1, S2_OPEN));
        transport.setCurrentGenerationId(MIGRATED, Optional.of(S2_OPEN.getId()));
        // S1's checkpoints were deleted when the table moved on to S2.
        transport.setTableFullyConsumedTimestamp(MIGRATED, minute(10));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED, VNODES))) {
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= 10);
            tracker.checkNoAdditionalConfigureWorkers(MIGRATED);

            if (epochListed) {
                cql.setTableTimestamps(MIGRATED, EPOCH, T_S, minute(40));
            } else {
                cql.setTableTimestamps(MIGRATED, T_S, minute(40));
            }
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S2_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1, VNODES));
            sleepMs(50);
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        assertEquals(Collections.emptySet(), transport.getSupersededTasks(MIGRATED, 0));
    }

    // A restart before T_s while the node asked lists only the epoch resumes the vnode generation.
    @Test
    public void restartWhileOnlyEpochIsListedResumesStoredVnodeGeneration() {
        cql.setUnknownGenerationsEmpty(true);
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        transport.setCurrentGenerationId(MIGRATED, Optional.of(V2.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2, MIGRATED));

            cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        assertEquals(Collections.emptySet(), transport.getSupersededTasks(MIGRATED, 0));
    }

    // A stored tablet stream set that expired and is not listed any more: start at the first listed.
    @Test
    public void restartFromExpiredTabletSetStartsAtFirstListed() {
        cql.setUnknownGenerationsEmpty(true);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(NATIVE, true);
        cql.setTableTimestamps(NATIVE, minute(12));
        tabletSets.put(NATIVE, List.of(N1_OPEN));
        transport.setCurrentGenerationId(NATIVE, Optional.of(new GenerationId(minute(3))));

        try (MasterThread master = new MasterThread(transport, cql, tables(NATIVE, VNODES))) {
            tracker.awaitConfigureWorkers(NATIVE, tabletTasks(N1_OPEN, NATIVE));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));
        }

        tracker.checkNoAdditionalConfigureWorkers(NATIVE);
    }

    // A start time after T_s.
    @Test
    public void firstStartAfterTsReadsOnlyTabletStreams() {
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S, minute(40));
        tabletSets.put(MIGRATED, List.of(S1, S2_OPEN));
        // Start time 45: everything before the second tablet stream set has expired.
        cql.setTablesTTL(Collections.singletonMap(MIGRATED, Optional.of(TimeUnit.MINUTES.toSeconds(15))));
        Clock minute60 = Clock.fixed(minute(60).toDate().toInstant(), ZoneOffset.UTC);

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED), minute60)) {
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S2_OPEN, MIGRATED));
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    // The epoch row was dropped once T_s became older than the TTL.
    @Test
    public void tableListedWithoutEpochReadsOnlyTabletStreams() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, T_S, minute(40));
        tabletSets.put(MIGRATED, List.of(S1, S2_OPEN));
        // Stored before the epoch was dropped.
        transport.setCurrentGenerationId(MIGRATED, Optional.of(V2.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1, VNODES));
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        assertEquals(vnodeTasks(V2, MIGRATED).keySet(), transport.getSupersededTasks(MIGRATED, 0));
    }

    // A vnode generation created after the finalization but before T_s, seen first.
    @Test
    public void vnodeGenerationBeforeTsSeenFirstIsFollowedUntilTs() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH);

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));

            cql.setGenerationMetadatas(List.of(V1, V2_OPEN));
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(16));
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2_OPEN, MIGRATED));

            tabletSets.put(MIGRATED, List.of(S1_OPEN));
            cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
            awaitChecks(vnodeTasks(V2_OPEN, MIGRATED).keySet(), T_S, 5);
            tracker.checkNoAdditionalConfigureWorkers(MIGRATED);

            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    // The same vnode generation, visible only after T_s was listed.
    @Test
    public void vnodeGenerationBeforeTsSeenAfterTsIsFollowedUntilTs() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        transport.setTableFullyConsumedTimestamp(MIGRATED, minute(14));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));
            awaitChecks(vnodeTasks(V1_OPEN, MIGRATED).keySet(), T_S, 5);

            // V2 starts before T_s: V1 now ends at V2 for MIGRATED, not at T_s.
            cql.setGenerationMetadatas(List.of(V1, V2_OPEN));
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(16));
            transport.setTableFullyConsumedTimestamp(VNODES, minute(16));
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V2_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V2_OPEN, VNODES));

            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        tracker.checkNoAdditionalConfigureWorkers(VNODES);
    }

    // A migrated table and a table that stays on vnodes, in one consumer.
    @Test
    public void migratedAndVnodeTablesMoveIndependently() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));

            // MIGRATED alone moves to its tablet streams.
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));

            // A vnode generation after T_s: VNODES alone follows it.
            cql.setGenerationMetadatas(List.of(V1_TO_40, V40_OPEN));
            awaitChecks(vnodeTasks(V1_TO_40, VNODES).keySet(), minute(40), 5);
            tracker.checkNoAdditionalConfigureWorkers(VNODES);
            transport.setTableFullyConsumedTimestamp(VNODES, minute(41));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V40_OPEN, VNODES));
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
        tracker.checkNoAdditionalConfigureWorkers(VNODES);
        assertOnlyTableCheckedAgainst(T_S, vnodeTasks(V1_OPEN, MIGRATED).keySet());
    }

    // A migrated table and a native tablets table, in one consumer.
    @Test
    public void migratedAndNativeTabletsTablesTogether() {
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        cql.setTableTimestamps(NATIVE, minute(12));
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        tabletSets.put(NATIVE, List.of(N1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED, NATIVE))) {
            tracker.awaitConfigureWorkers(NATIVE, tabletTasks(N1_OPEN, NATIVE));
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));

            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }

        tracker.checkNoAdditionalConfigureWorkers(NATIVE);
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    // A vnodes-only consumer stays on the vnode model and never looks its tables up.
    @Test
    public void vnodeOnlyConsumerKeepsVnodeModel() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(V1_OPEN, tables);
            cql.setGenerationMetadatas(List.of(V1, V2_OPEN));
            transport.setGenerationFullyConsumed(V1);
            tracker.awaitConfigureWorkers(V2_OPEN, tables);
            int fetches = cql.getFetchCount();
            AWAIT.until(() -> cql.getFetchCount() >= fetches + 10);
        }

        tracker.checkNoAdditionalConfigureWorkers();
        assertEquals(0, transport.getStopWorkersCount());
        assertEquals(0, cql.getTableTimestampsFetchCount(MIGRATED) + cql.getTableTimestampsFetchCount(VNODES));
    }

    // Failing lookups of a table the driver reports as tablets keep the vnode model running.
    @Test
    public void failingLookupsKeepVnodeModelUntilTableIsListed() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(V1_OPEN, tables);
            cql.setFailTableGenerationTimestamps(true);
            cql.setUsesTablets(MIGRATED, true);
            cql.setTableTimestamps(MIGRATED, EPOCH);
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= 10);
            tracker.checkNoAdditionalConfigureWorkers();

            cql.setFailTableGenerationTimestamps(false);
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));
            int polls = cql.getTableTimestampsFetchCount(MIGRATED);
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= polls + 5);
        }

        assertEquals(1, transport.getStopWorkersCount());
        assertEquals(0, cql.getTableTimestampsFetchCount(VNODES));
    }

    // A tablets table not listed yet may have been migrated from vnodes: the master waits.
    @Test
    public void tabletOnlyConsumerWaitsUntilTableIsListed() {
        cql.setUsesTablets(true);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        tabletSets.put(NATIVE, List.of(N1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables(NATIVE))) {
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(NATIVE) >= 10);
            assertEquals(0, transport.getConfigureWorkersInvocationsCount());

            cql.setTableTimestamps(NATIVE, minute(12));
            tracker.awaitConfigureWorkers(NATIVE, tabletTasks(N1_OPEN, NATIVE));
            sleepMs(50);
        }

        tracker.checkNoAdditionalConfigureWorkers(NATIVE);
        assertEquals(1, transport.getConfigureWorkersInvocationsCount());
    }

    // With a failing lookup the table may have been migrated: the tablet model would start it at T_s.
    @Test
    public void failingLookupOfTabletsTableWaits() {
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));
        cql.setFailTableGenerationTimestamps(true);

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= 10);
            assertEquals(0, transport.getConfigureWorkersInvocationsCount());

            cql.setFailTableGenerationTimestamps(false);
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
        }

        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    // Tablets-only, every table listed without the epoch: the tablet model, as without the hooks.
    @Test
    public void tabletOnlyConsumerKeepsTabletModel() {
        TableName nativeToo = new TableName("ks_tablets", "t2");
        GenerationMetadata n1 = N1_OPEN.withEnd(minute(50));
        GenerationMetadata n2 = mockGenerationMetadata(minute(50), Optional.empty(), 3, 1);
        GenerationMetadata other = mockGenerationMetadata(minute(7), Optional.empty(), 2, 1);
        cql.setUsesTablets(true);
        cql.setTableTimestamps(NATIVE, minute(12), minute(50));
        cql.setTableTimestamps(nativeToo, minute(7));
        tabletSets.put(NATIVE, List.of(n1, n2));
        tabletSets.put(nativeToo, List.of(other));

        try (MasterThread master = new MasterThread(transport, cql, tables(NATIVE, nativeToo))) {
            tracker.awaitConfigureWorkers(NATIVE, tabletTasks(n1, NATIVE));
            tracker.awaitConfigureWorkers(nativeToo, tabletTasks(other, nativeToo));
            transport.setTableFullyConsumedTimestamp(NATIVE, minute(51));
            tracker.awaitConfigureWorkers(NATIVE, tabletTasks(n2, NATIVE));
        }

        tracker.checkNoAdditionalConfigureWorkers(NATIVE);
        tracker.checkNoAdditionalConfigureWorkers(nativeToo);
        // Only the model choice looked: the per-table model would look again when starting.
        assertEquals(1, cql.getTableTimestampsFetchCount(NATIVE));
    }

    @Test
    public void withoutTransportSupportMixedTablesStillFail() {
        transport.setSupportsPerTableVnodeTasks(false);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_OPEN));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED, VNODES))) {
            // The master retries every 5 ms; each attempt fails on the mixed configuration.
            sleepMs(100);
        }

        assertEquals(0, transport.getConfigureWorkersInvocationsCount());
        assertEquals(0, cql.getTableTimestampsFetchCount(MIGRATED));
    }

    // A node that no longer lists the table must not bring the vnode model back after a restart.
    @Test
    public void perTableReadingSurvivesMasterRestartWhileListingLags() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        transport.setCurrentGenerationId(Optional.of(V1_OPEN.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(V1_OPEN, tables);
            cql.setUsesTablets(MIGRATED, true);
            cql.setTableTimestamps(MIGRATED, EPOCH);
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));

            // The master restarts while the node asked does not list the table.
            cql.setTableTimestamps(MIGRATED);
            cql.setShouldInjectFailure(true);
            AWAIT.until(() -> cql.getFailedFetchCount() > 5);
            cql.setShouldInjectFailure(false);

            // Each table resumes on its own, from the same vnode generation.
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));
            assertTrue(transport.getStopWorkersCount() >= 2);
        }

        // Only the first configuration was of all tables together.
        assertEquals(1 + transport.getConfigureWorkersInvocationsCount(MIGRATED)
                        + transport.getConfigureWorkersInvocationsCount(VNODES),
                transport.getConfigureWorkersInvocationsCount());
    }

    // The next node asked does not list the table yet: no return to the vnode model, no wait.
    @Test
    public void switchToPerTableReadingIsKeptWhenNextLookupLags() {
        Set<TableName> tables = tables(MIGRATED, VNODES);
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        transport.setCurrentGenerationId(Optional.of(V1_OPEN.getId()));

        try (MasterThread master = new MasterThread(transport, cql, tables)) {
            tracker.awaitConfigureWorkers(V1_OPEN, tables);
            cql.queueTableTimestamps(MIGRATED, EPOCH);
            cql.setUsesTablets(MIGRATED, true);

            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            tracker.awaitConfigureWorkers(VNODES, vnodeTasks(V1_OPEN, VNODES));
            int polls = cql.getTableTimestampsFetchCount(MIGRATED);
            AWAIT.until(() -> cql.getTableTimestampsFetchCount(MIGRATED) >= polls + 10);
        }

        assertEquals(1, transport.getStopWorkersCount());
        // The vnode model's configuration and one per table.
        assertEquals(3, transport.getConfigureWorkersInvocationsCount());
    }

    // A node that lists T_s but has no streams for it yet must not let the table skip that set.
    @Test
    public void firstTabletSetWithoutStreamsIsRetried() {
        cql.setGenerationMetadatas(List.of(V1_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S);
        tabletSets.put(MIGRATED, List.of(S1_NO_STREAMS));

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED))) {
            tracker.awaitConfigureWorkers(MIGRATED, vnodeTasks(V1_OPEN, MIGRATED));
            transport.setTableFullyConsumedTimestamp(MIGRATED, minute(21));
            awaitChecks(vnodeTasks(V1_OPEN, MIGRATED).keySet(), T_S, 10);
            tracker.checkNoAdditionalConfigureWorkers(MIGRATED);

            tabletSets.put(MIGRATED, List.of(S1_OPEN));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S1_OPEN, MIGRATED));
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    // The same for a later set, when the first one expired before the table got to it.
    @Test
    public void laterTabletSetWithoutStreamsIsRetried() {
        cql.setGenerationMetadatas(List.of(V1, V2, V3_OPEN));
        cql.setUsesTablets(MIGRATED, true);
        cql.setTableTimestamps(MIGRATED, EPOCH, T_S, minute(40));
        tabletSets.put(MIGRATED, List.of(S1, mockGenerationMetadata(minute(40), Optional.empty(), 3, 0)));
        // Start time 45: everything before the second tablet stream set has expired.
        cql.setTablesTTL(Collections.singletonMap(MIGRATED, Optional.of(TimeUnit.MINUTES.toSeconds(15))));
        Clock minute60 = Clock.fixed(minute(60).toDate().toInstant(), ZoneOffset.UTC);

        try (MasterThread master = new MasterThread(transport, cql, tables(MIGRATED), minute60)) {
            AWAIT.until(() -> cql.getFetchCount() >= 20);
            tracker.checkNoAdditionalConfigureWorkers(MIGRATED);

            tabletSets.put(MIGRATED, List.of(S1, S2_OPEN));
            tracker.awaitConfigureWorkers(MIGRATED, tabletTasks(S2_OPEN, MIGRATED));
        }
        tracker.checkNoAdditionalConfigureWorkers(MIGRATED);
    }

    private void awaitChecks(Set<TaskId> tasks, Timestamp until, int count) {
        AWAIT.until(() -> transport.getAreTasksFullyConsumedUntilInvocations().stream()
                .filter(check -> check.getKey().equals(tasks) && check.getValue().equals(until))
                .count() >= count);
    }

    // Every check against `until` was of exactly these tasks.
    private void assertOnlyTableCheckedAgainst(Timestamp until, Set<TaskId> tasks) {
        transport.getAreTasksFullyConsumedUntilInvocations().stream()
                .filter(check -> check.getValue().equals(until))
                .forEach(check -> assertEquals(tasks, check.getKey()));
    }

    private void assertNoCheckAgainst(Timestamp until) {
        assertTrue(transport.getAreTasksFullyConsumedUntilInvocations().stream()
                .noneMatch(check -> check.getValue().equals(until)), () -> "a check against " + until);
    }

    private static Map<TaskId, SortedSet<StreamId>> vnodeTasks(GenerationMetadata generation, TableName table) {
        return generationMetadataToTaskMap(generation, Collections.singleton(table));
    }

    private static Map<TaskId, SortedSet<StreamId>> tabletTasks(GenerationMetadata generation, TableName table) {
        return tabletGenerationMetadataToTaskMap(generation, table);
    }

    private static Set<TableName> tables(TableName... tables) {
        return new HashSet<>(Arrays.asList(tables));
    }

    private static void sleepMs(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Timestamp minute(long minutesAfterEpoch) {
        return new Timestamp(new Date(TimeUnit.MINUTES.toMillis(minutesAfterEpoch)));
    }
}
