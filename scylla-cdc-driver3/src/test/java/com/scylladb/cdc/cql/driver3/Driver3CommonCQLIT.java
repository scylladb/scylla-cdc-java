package com.scylladb.cdc.cql.driver3;

import com.datastax.driver.core.exceptions.QueryValidationException;
import com.scylladb.cdc.cql.MasterCQL;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.worker.ChangeSchema;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Driver3CommonCQLIT extends BaseScyllaIntegrationTest {
    @Test
    public void testTTLUsesExactTableName() throws Exception {
        driverSession.execute("CREATE TABLE ks.events (id int PRIMARY KEY) " +
                "WITH cdc = {'enabled': true, 'ttl': 0}");
        driverSession.execute("CREATE TABLE ks.\"Events\" (id int, value int PRIMARY KEY) " +
                "WITH cdc = {'enabled': true, 'ttl': 1234}");

        assertEquals(Optional.of(1234L), fetchTTL("ks", "Events"));
        assertEquals(Optional.empty(), fetchTTL("ks", "events"));

        driverSession.execute("INSERT INTO ks.\"Events\" (id, value) VALUES (1, 2)");
        ChangeSchema schema = Driver3SchemaFactory.getChangeSchema(
                driverSession.execute("SELECT * FROM ks.\"Events_scylla_cdc_log\"").one(),
                driverCluster.getMetadata());
        assertEquals(ChangeSchema.ColumnKind.REGULAR, schema.getColumnDefinition("id").getBaseTableColumnKind());
    }

    @Test
    public void testTTLUsesExactKeyspaceName() throws Exception {
        driverSession.execute("CREATE TABLE ks.events (id int PRIMARY KEY) " +
                "WITH cdc = {'enabled': true, 'ttl': 17}");
        try {
            driverSession.execute("DROP KEYSPACE IF EXISTS \"Ks\"");
            String createKeyspace = "CREATE KEYSPACE \"Ks\" WITH replication = " +
                    "{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}";
            try {
                driverSession.execute(createKeyspace + " AND tablets = {'enabled': false}");
            } catch (QueryValidationException e) {
                if (e.getMessage() != null && e.getMessage().contains("Unknown property 'tablets'")) {
                    driverSession.execute(createKeyspace);
                } else {
                    throw e;
                }
            }
            driverSession.execute("CREATE TABLE \"Ks\".events (id int, value int PRIMARY KEY) " +
                    "WITH cdc = {'enabled': true, 'ttl': 42}");
            driverSession.execute("CREATE TABLE \"Ks\".only_upper (id int PRIMARY KEY) " +
                    "WITH cdc = {'enabled': true}");

            assertEquals(Optional.of(42L), fetchTTL("Ks", "events"));
            assertEquals(Optional.of(17L), fetchTTL("ks", "events"));
            driverSession.execute("INSERT INTO \"Ks\".events (id, value) VALUES (1, 2)");
            ChangeSchema schema = Driver3SchemaFactory.getChangeSchema(
                    driverSession.execute("SELECT * FROM \"Ks\".events_scylla_cdc_log").one(),
                    driverCluster.getMetadata());
            assertEquals(ChangeSchema.ColumnKind.REGULAR, schema.getColumnDefinition("id").getBaseTableColumnKind());
            MasterCQL masterCQL = new Driver3MasterCQL(buildLibrarySession());
            assertEquals(Optional.empty(), masterCQL.validateTable(new TableName("Ks", "only_upper"))
                    .get(SCYLLA_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        } finally {
            driverSession.execute("DROP KEYSPACE IF EXISTS \"Ks\"");
        }
    }

    @Test
    public void testMasterMetadataUsesExactNames() throws Exception {
        driverSession.execute("CREATE TABLE ks.events (id int PRIMARY KEY)");
        driverSession.execute("CREATE TABLE ks.\"Events\" (id int PRIMARY KEY) " +
                "WITH cdc = {'enabled': true}");
        MasterCQL masterCQL = new Driver3MasterCQL(buildLibrarySession());

        assertEquals(Optional.empty(), masterCQL.validateTable(new TableName("ks", "Events"))
                .get(SCYLLA_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        assertTrue(masterCQL.validateTable(new TableName("ks", "events"))
                .get(SCYLLA_TIMEOUT_MS, TimeUnit.MILLISECONDS).isPresent());
        assertFalse(masterCQL.usesTablets(new TableName("ks", "Events")));
        assertThrows(IllegalArgumentException.class,
                () -> masterCQL.usesTablets(new TableName("KS", "Events")));
    }

    @Test
    public void testValidationRejectsMissingExactKeyspace() throws Exception {
        driverSession.execute("CREATE TABLE ks.events (id int PRIMARY KEY) " +
                "WITH cdc = {'enabled': true}");
        MasterCQL masterCQL = new Driver3MasterCQL(buildLibrarySession());

        assertEquals(Optional.empty(), masterCQL.validateTable(new TableName("ks", "events"))
                .get(SCYLLA_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        assertTrue(masterCQL.validateTable(new TableName("KS", "events"))
                .get(SCYLLA_TIMEOUT_MS, TimeUnit.MILLISECONDS).isPresent());
    }

    private Optional<Long> fetchTTL(String keyspace, String table) throws Exception {
        MasterCQL masterCQL = new Driver3MasterCQL(buildLibrarySession());
        return masterCQL.fetchTableTTL(new TableName(keyspace, table))
                .get(SCYLLA_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }
}
