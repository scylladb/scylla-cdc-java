package com.scylladb.cdc.cql;

import com.google.common.base.Preconditions;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.Timestamp;
import com.scylladb.cdc.model.master.GenerationMetadata;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class MockMasterCQL implements MasterCQL {
    private volatile List<GenerationMetadata> generationMetadatas;
    private volatile Map<TableName, List<GenerationMetadata>> tableGenerationMetadatas = new HashMap<>();
    private volatile Map<TableName, Optional<Long>> tablesTTL = new HashMap<>();
    private volatile boolean shouldInjectFailure = false;
    private volatile boolean usesTablets = false;
    private final Map<TableName, Boolean> tableUsesTablets = new ConcurrentHashMap<>();
    private volatile boolean supportsTableGenerationTimestamps = false;
    private volatile boolean unknownGenerationsEmpty = false;
    private volatile boolean failTableGenerationTimestamps = false;
    private final Map<TableName, SortedSet<Timestamp>> tableTimestamps = new ConcurrentHashMap<>();
    private final Map<TableName, Queue<SortedSet<Timestamp>>> queuedTableTimestamps = new ConcurrentHashMap<>();
    private final Map<TableName, AtomicInteger> tableTimestampsFetchCounts = new ConcurrentHashMap<>();
    private final AtomicInteger failedFetchCount = new AtomicInteger(0);
    private final AtomicInteger successfulFetchCount = new AtomicInteger(0);

    public MockMasterCQL() {
        this(Collections.emptyList());
    }

    public MockMasterCQL(List<GenerationMetadata> generationMetadatas) {
        this.generationMetadatas = Preconditions.checkNotNull(generationMetadatas);
    }

    public void setGenerationMetadatas(List<GenerationMetadata> generationMetadatas) {
        this.generationMetadatas = Preconditions.checkNotNull(generationMetadatas);
    }

    public void setTablesTTL(Map<TableName, Optional<Long>> tablesTTL) {
        this.tablesTTL = tablesTTL;
    }

    public void setShouldInjectFailure(boolean injectFailure) {
        this.shouldInjectFailure = injectFailure;
    }

    public void setTableGenerationMetadatas(Map<TableName, List<GenerationMetadata>> tableGenerationMetadatas) {
        this.tableGenerationMetadatas = tableGenerationMetadatas;
    }

    public void setUsesTablets(boolean usesTablets) {
        this.usesTablets = usesTablets;
    }

    public void setUsesTablets(TableName tableName, boolean usesTablets) {
        tableUsesTablets.put(tableName, usesTablets);
    }

    public void setSupportsTableGenerationTimestamps(boolean supportsTableGenerationTimestamps) {
        this.supportsTableGenerationTimestamps = supportsTableGenerationTimestamps;
    }

    // Like the drivers: an unknown vnode generation has no streams and ends at the next one.
    public void setUnknownGenerationsEmpty(boolean unknownGenerationsEmpty) {
        this.unknownGenerationsEmpty = unknownGenerationsEmpty;
    }

    // What system.cdc_timestamps lists for the table, in any order.
    public void setTableTimestamps(TableName tableName, Timestamp... timestamps) {
        tableTimestamps.put(tableName, new TreeSet<>(Arrays.asList(timestamps)));
    }

    // Returned by the next fetch for the table only, before what setTableTimestamps() set.
    public void queueTableTimestamps(TableName tableName, Timestamp... timestamps) {
        queuedTableTimestamps.computeIfAbsent(tableName, t -> new ConcurrentLinkedQueue<>())
                .add(new TreeSet<>(Arrays.asList(timestamps)));
    }

    public void setFailTableGenerationTimestamps(boolean fail) {
        this.failTableGenerationTimestamps = fail;
    }

    public int getTableTimestampsFetchCount(TableName tableName) {
        AtomicInteger count = tableTimestampsFetchCounts.get(tableName);
        return count == null ? 0 : count.get();
    }

    public int getFailedFetchCount() {
        return failedFetchCount.get();
    }

    public int getSuccessfulFetchCount() {
        return successfulFetchCount.get();
    }

    public int getFetchCount() {
        return getFailedFetchCount() + getSuccessfulFetchCount();
    }

    @Override
    public CompletableFuture<Optional<GenerationId>> fetchFirstGenerationId() {
        if (shouldInjectFailure) {
            return injectFailure();
        } else {
            successfulFetchCount.incrementAndGet();
        }

        Optional<GenerationId> result = generationMetadatas.stream().map(GenerationMetadata::getId).min(Comparator.naturalOrder());
        return CompletableFuture.completedFuture(result);
    }

    @Override
    public CompletableFuture<GenerationMetadata> fetchGenerationMetadata(GenerationId id) {
        if (shouldInjectFailure) {
            return injectFailure();
        } else {
            successfulFetchCount.incrementAndGet();
        }

        Optional<GenerationMetadata> generationMetadata = generationMetadatas.stream().filter(g -> g.getId().equals(id)).findFirst();
        if (!generationMetadata.isPresent() && unknownGenerationsEmpty) {
            Optional<Timestamp> end = generationMetadatas.stream().map(GenerationMetadata::getStart)
                    .filter(start -> start.compareTo(id.getGenerationStart()) > 0).min(Comparator.naturalOrder());
            return CompletableFuture.completedFuture(new GenerationMetadata(id.getGenerationStart(), end, new TreeSet<>()));
        }
        return generationMetadata.map(CompletableFuture::completedFuture).orElseGet(() -> {
            CompletableFuture<GenerationMetadata> failedFuture = new CompletableFuture<>();
            failedFuture.completeExceptionally(new IllegalArgumentException(
                    String.format("Could not fetch generation metadata with id: %s", id)));
            return failedFuture;
        });
    }

    @Override
    public CompletableFuture<Optional<Timestamp>> fetchGenerationEnd(GenerationId id) {
        if (shouldInjectFailure) {
            return injectFailure();
        }

        // No successfulFetchCount increment, because we call
        // fetchGenerationMetadata which increments it itself.

        return fetchGenerationMetadata(id).thenApply(GenerationMetadata::getEnd);
    }

    @Override
    public CompletableFuture<Optional<Long>> fetchTableTTL(TableName tableName) {
        if (shouldInjectFailure) {
            return injectFailure();
        } else {
            successfulFetchCount.incrementAndGet();
        }

        Optional<Long> ttl = tablesTTL.getOrDefault(tableName, Optional.empty());
        return CompletableFuture.completedFuture(ttl);
    }

    @Override
    public CompletableFuture<Optional<Throwable>> validateTable(TableName table) {
        if (shouldInjectFailure) {
            return injectFailure();
        } else {
            successfulFetchCount.incrementAndGet();
        }

        // All tables are correct. (Present and with CDC enabled).
        return CompletableFuture.completedFuture(Optional.empty());
    }

    private <T> CompletableFuture<T> injectFailure() {
        failedFetchCount.incrementAndGet();

        String calleeName = Thread.currentThread().getStackTrace()[2].getMethodName();
        CompletableFuture<T> result = new CompletableFuture<>();
        result.completeExceptionally(new IllegalAccessError(String.format("Injected %s() fail.", calleeName)));
        return result;
    }

    @Override
    public CompletableFuture<GenerationId> fetchFirstTableGenerationId(TableName table) {
        if (shouldInjectFailure) {
            return injectFailure();
        }

        List<GenerationMetadata> metas = tableGenerationMetadatas.getOrDefault(table, new ArrayList<>());
        if (metas.isEmpty()) {
            CompletableFuture<GenerationId> failedFuture = new CompletableFuture<>();
            failedFuture.completeExceptionally(new IllegalArgumentException("No table generation metadata for table: " + table));
            return failedFuture;
        }

        return CompletableFuture.completedFuture(metas.get(0).getId());
    }

    @Override
    public CompletableFuture<GenerationMetadata> fetchTableGenerationMetadata(TableName table, GenerationId generationId) {
        if (shouldInjectFailure) {
            return injectFailure();
        }

        List<GenerationMetadata> metas = tableGenerationMetadatas.getOrDefault(table, new ArrayList<>());
        for (GenerationMetadata meta : metas) {
            if (meta.getId().equals(generationId)) {
                return CompletableFuture.completedFuture(meta);
            }
        }
        CompletableFuture<GenerationMetadata> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new IllegalArgumentException(
            String.format("Could not fetch table generation metadata with id: %s for table: %s", generationId, table)));
        return failedFuture;
    }

    @Override
    public CompletableFuture<Optional<Timestamp>> fetchTableGenerationEnd(TableName table, GenerationId generationId) {
        if (shouldInjectFailure) {
            return injectFailure();
        }

        // Find the metadata for this generation
        List<GenerationMetadata> metas = tableGenerationMetadatas.getOrDefault(table, new ArrayList<>());
        for (GenerationMetadata meta : metas) {
            if (meta.getId().equals(generationId)) {
                return CompletableFuture.completedFuture(meta.getEnd());
            }
        }

        // If generation not found, return empty
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    public Boolean usesTablets(TableName tableName) {
        return tableUsesTablets.getOrDefault(tableName, usesTablets);
    }

    @Override
    public boolean supportsTableGenerationTimestamps() {
        return supportsTableGenerationTimestamps;
    }

    @Override
    public CompletableFuture<SortedSet<Timestamp>> fetchTableGenerationTimestamps(TableName table) {
        tableTimestampsFetchCounts.computeIfAbsent(table, t -> new AtomicInteger()).incrementAndGet();
        if (shouldInjectFailure || failTableGenerationTimestamps) {
            return injectFailure();
        }
        successfulFetchCount.incrementAndGet();
        Queue<SortedSet<Timestamp>> queued = queuedTableTimestamps.get(table);
        SortedSet<Timestamp> next = queued == null ? null : queued.poll();
        return CompletableFuture.completedFuture(new TreeSet<>(
                next != null ? next : tableTimestamps.getOrDefault(table, Collections.emptySortedSet())));
    }
}
