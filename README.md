# scylla-cdc-java
[![Tests](https://img.shields.io/github/workflow/status/scylladb/scylla-cdc-java/Tests/master?label=Tests)](https://github.com/scylladb/scylla-cdc-java/actions/workflows/tests.yml) [![Release](https://img.shields.io/maven-central/v/com.scylladb/scylla-cdc-base?label=Release)](https://search.maven.org/search?q=g:com.scylladb%20AND%20a:scylla-cdc*) 

scylla-cdc-java is a library that makes it easy to develop Java applications consuming the [Scylla CDC log](https://docs.scylladb.com/using-scylla/cdc/). The library automatically and transparently handles errors and topology changes of the underlying Scylla cluster. It provides a simple API for reading the CDC log, as well as examples and ready-made tools, such as replicator.

It is recommended to get familiar with the Scylla CDC documentation first, in order to understand the concepts used in the documentation of scylla-cdc-java: https://docs.scylladb.com/using-scylla/cdc/.

The repository contains two example applications that use the library:
- [Printer](scylla-cdc-printer): connects to the Scylla cluster and prints all changes from CDC log for a selected table.
- [Replicator](scylla-cdc-replicator): replicates a table from a source Scylla cluster to a destination Scylla cluster by reading the CDC log.

## Scylla CDC Source Connector
[Scylla CDC Source Connector](https://github.com/scylladb/scylla-cdc-source-connector) is a source connector capturing row-level changes in the tables of a Scylla cluster. It is a Debezium connector, compatible with Kafka Connect (with Kafka 2.6.0+) and built on top of scylla-cdc-java library.

Read [here](https://github.com/scylladb/scylla-cdc-source-connector) more about the Connector and how to install and configure it.

## Why Use a Library?
Scylla's design of CDC is based on the concept of CDC log tables. For every table whose changes you wish to track, an associated CDC log table is created. We refer to this new table as the CDC log table and the original table as a base table. Every time you modify your data in the base table — insert, update or delete — this fact is recorded by inserting one or more rows to the corresponding CDC log table.

This approach makes it possible to use tools that already exist in order to read from a CDC log. Everything is accessible through CQL and the schema of CDC log tables is documented by us, so it's possible to write an application consuming CDC with the help of a driver (or even `cqlsh`).

However, the CDC log format is more complicated than a single queue of events. You need to know the design of Scylla CDC well in order to implement an application that is performant and robust. Fortunately, the `scylla-cdc-java` library will handle those concerns for you. You can use its convenient API so that you can concentrate on writing the business logic of your application.

## Installation

The latest release of scylla-cdc-java is available on Maven Central. You can integrate it in your application by using the following Maven dependencies:
```xml
<dependency>
    <groupId>com.scylladb</groupId>
    <artifactId>scylla-cdc-lib</artifactId>
    <version>1.1.0</version>
</dependency>
```

You can also build the library from source by using the following commands:
```bash
git clone https://github.com/scylladb/scylla-cdc-java.git
cd scylla-cdc-java
mvn clean install
```

By default, during the installation, a suite of Docker integration tests are run. If you wish to disable them, pass a
`-DskipITs` flag: `mvn clean install -DskipITs`.

## Getting started

The following code snippet establishes a connection to local Scylla cluster (`127.0.0.1`) and starts printing CDC log rows from CDC table of `ks.table`.

```java
RawChangeConsumerProvider changeConsumerProvider = threadId -> {
    RawChangeConsumer changeConsumer = change -> {
        System.out.println(change);
        return CompletableFuture.completedFuture(null);
    };
    return changeConsumer;
};

try (CDCConsumer consumer = CDCConsumer.builder()
        .addContactPoint("127.0.0.1")
        .addTable(new TableName("ks", "table"))
        .withConsumerProvider(changeConsumerProvider)
        .withWorkersCount(1).build()) {
    consumer.start();
    Thread.sleep(10000);
} catch (InterruptedException e) {
    e.printStackTrace();
}
```

The consumer is started as a single-thread CDC consumer and reads the CDC log for 10 seconds.

**Next steps: read more about how to use the library in the [Printer example application documentation](scylla-cdc-printer).**

## Confidence window

`CDCConsumer.Builder.withConfidenceWindowSizeMs()` defaults to 30,000 ms. The reader waits until
the end of a CDC query window is older than its own clock by this amount before querying and
advancing progress through that window. The wait reduces the chance of missing an older CDC
entry that becomes visible after a newer one.

Whether you keep the default or change it, check the effective timeout for writes to the original
CDC-enabled **base table**, rather than the CDC log table. Check ScyllaDB's
`write_request_timeout_in_ms` (2,000 ms by default), applicable service levels, and the original
CQL write queries for `USING TIMEOUT`. Choose a window longer than that timeout and leave
additional margin for clock skew between the reader and the host assigning write timestamps
(the application or a ScyllaDB node), and for late replica writes. With client-side timestamps,
allow for time spent in the client queue, retries, and speculative executions after timestamp
assignment. Writes using explicitly old `USING TIMESTAMP` values, such as backfills, can fall
outside any practical confidence window.

By default, the CDC log is read at LOCAL_QUORUM. For a guaranteed overlap between
acknowledged base-table writes and CDC reads, use LOCAL_QUORUM with the write and read
coordinators in the same datacenter, or write at ALL. Writes acknowledged only in another
datacenter, or at ONE, LOCAL_ONE, or ANY, may not yet be visible to a LOCAL_QUORUM read.
The timeout is a starting point, not a guarantee that every write will be visible by then.
Shorter confidence windows can reduce latency but increase the risk of missing late entries;
`withQueryTimeWindowSizeMs()` affects latency separately.

Configure `CDCConsumer.Builder.withLocalDCName("dc1")` to keep reads in the datacenter
of the base-table write coordinators. Without this option, routing can use any datacenter.
For base-table writes at global QUORUM, use
`CDCConsumer.Builder.withConsistencyLevel(CQLConfiguration.ConsistencyLevel.QUORUM)`
to retain guaranteed read/write overlap. LOCAL_QUORUM reads do not generally overlap global
QUORUM writes. Both settings are also available on the lower-level `CQLConfiguration.Builder`.
Generation and topology queries use a separate policy: QUORUM when the
driver knows more than one host, and ONE otherwise.

## Checkpoint persistence (CDCStateStore)

By default, `CDCConsumer` keeps all read progress in memory. This means that if the process
restarts, it will re-read from the beginning of the CDC log. For production use cases that need
to resume from the last consumed change, plug in a persistent `CDCStateStore`:

```java
JedisPool pool = new JedisPool("redis-host", 6379);
CDCStateStore store = new RedisStateStore(pool);   // see examples/scylla-cdc-state-redis

try (CDCConsumer consumer = CDCConsumer.builder()
        .addContactPoint("scylla-node")
        .addTable("my_keyspace", "my_table")
        .withConsumer(change -> processChange(change))
        .withStateStore(store)           // <-- plug in here
        .build()) {
    consumer.start();
    // consumer now resumes from the last checkpoint after restart
}
```

### Available implementations

| Module | Class | Persistence |
|--------|-------|-------------|
| `scylla-cdc-lib` | *(default — no store)* | In-process `ConcurrentHashMap`, lost on restart |
| `scylla-cdc-lib` | `InMemoryStateStore` | In-process memory, lost on restart |
| `examples/scylla-cdc-state-redis` | `RedisStateStore` (example) | Redis (Jedis client), survives restart |

An example Redis-backed implementation is provided in `examples/scylla-cdc-state-redis/`.
It is not published to Maven Central — copy and adapt it as a starting point for your own
persistent `CDCStateStore` implementation:

```java
// From examples/scylla-cdc-state-redis — adapt to your own backend
JedisPool pool = new JedisPool("redis-host", 6379);
CDCStateStore store = new RedisStateStore(pool);
```

The Redis user must have permission to run `MULTI` and `EXEC` for atomic window
transitions. A Redis proxy must support both commands.

### Custom implementations

Implement the `CDCStateStore` interface to use any backend (SQL, etcd, DynamoDB, etc.):

```java
public class MyStore implements CDCStateStore {
    @Override public Map<TaskId, TaskState> loadTaskStates(Set<TaskId> tasks) { ... }
    @Override public void saveTaskState(TaskId task, TaskState state) { ... }
    @Override public void deleteTaskStates(Set<TaskId> tasks) { ... }
    @Override public Optional<GenerationId> loadGenerationId() { ... }
    @Override public void saveGenerationId(GenerationId id) { ... }
    @Override public Optional<GenerationId> loadGenerationId(TableName table) { ... }
    @Override public void saveGenerationId(TableName table, GenerationId id) { ... }
}
```

### Horizontal scaling

`CDCConsumer` is a single-instance library. Sharing the same persistent store across multiple
concurrent `CDCConsumer` instances is **not supported** and may produce duplicate deliveries or
state corruption. For horizontal scaling, use the
[Scylla CDC Source Connector](https://github.com/scylladb/scylla-cdc-source-connector) for
Kafka Connect, which distributes work across multiple tasks via Kafka's built-in offset
mechanism.

## Keyspaces migrated from vnodes to tablets

When ScyllaDB migrates a keyspace from vnodes to tablets, the CDC log of its tables keeps
working, but a table's changes up to its switch are in the streams of the vnode-based CDC
generations, and later changes in the table's tablet streams. The switch is the timestamp listed
for the table in `system.cdc_timestamps` after the one at the unix epoch.

`CDCConsumer` follows each table across the migration: it reads the table from the vnode-based
generations until its switch, then from its tablet streams, once the table's changes before the
switch are consumed. The other tables of the consumer keep their own source. A consumer can also
read tables of vnode-based and tablet keyspaces together, which earlier versions of the library
refused with a "Mixed tablet configuration" error.

A consumer built on `Master` with its own `MasterTransport` or `MasterCQL` follows the switch
only if both implement the hooks: `MasterCQL.supportsTableGenerationTimestamps()` and
`MasterTransport.supportsPerTableVnodeTasks()`. Otherwise it reads either the vnode-based
generations or the tablet streams, depending on whether the keyspace uses tablets: running
through the end of the migration, it gets no changes after the switch, and started after the
end of the migration, no changes before the switch.

Once `CDCConsumer` has read a table this way, a persistent `CDCStateStore` can hold a vnode-based
generation for that table (`loadGenerationId(TableName)`). Earlier versions of the library don't
expect one there, and can skip or re-read changes if they are started with such a store: don't
downgrade the library without starting from an empty store.

## Useful links

- [Scylla Docs - Change Data Capture (CDC)](https://docs.scylladb.com/using-scylla/cdc/)
- [Scylla University - Change Data Capture (CDC)](https://university.scylladb.com/courses/scylla-operations/lessons/change-data-capture-cdc/)
- [ScyllaDB YouTube - Change Data Capture in Scylla](https://www.youtube.com/watch?v=392Nbfrq7Dg)
- [ScyllaDB Blog - Consuming CDC with Java and Go](https://www.scylladb.com/2021/02/09/consuming-cdc-with-java-and-go/)
- [ScyllaDB Blog - Using Change Data Capture (CDC) in Scylla](https://www.scylladb.com/2020/07/23/using-change-data-capture-cdc-in-scylla/)
- [scylla-cdc-go - A library for Go](https://github.com/scylladb/scylla-cdc-go)

## Contact

Use the [GitHub Issues](https://github.com/scylladb/scylla-cdc-java/issues) to report bugs or errors. You can also join [ScyllaDB-Users Slack channel](http://slack.scylladb.com/) and discuss on `#cdc` channel.

## License

The library is licensed under Apache License 2.0. You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0 or in the LICENSE.txt file in the repository.

## Releases

Maintainers: see [release signing and recovery](scripts/release/SIGNING.md) for
the protected validation/approval/publishing flow and local release commands.
