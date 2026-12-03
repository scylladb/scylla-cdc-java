package com.scylladb.cdc.cql.driver3;

import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.UDTValue;
import com.scylladb.cdc.model.TableName;
import com.scylladb.cdc.model.worker.cql.Field;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Driver3ToLibraryTranslatorIT extends BaseScyllaIntegrationTest {
    @Test
    public void preservesRawUdtFieldNames() throws Exception {
        String[] names = {"MyField", "myfield", "select", "a\"b", "\"field\"", "field"};
        String definitions = Arrays.stream(names)
                .map(name -> Metadata.quote(name) + " int").collect(Collectors.joining(", "));
        driverSession.execute("CREATE TYPE ks.field_names (" + definitions + ")");
        driverSession.execute("CREATE TABLE ks.field_names_table (pk int PRIMARY KEY, v frozen<field_names>) "
                + "WITH cdc = {'enabled': true}");
        UDTValue value = driverCluster.getMetadata().getKeyspace("ks").getUserType("field_names").newValue();
        for (int i = 0; i < names.length; i++) {
            value.setInt(i, 100 + i);
        }
        driverSession.execute("INSERT INTO ks.field_names_table (pk, v) VALUES (1, ?)", value);

        // Read through the library: failsafe runs against the shaded jar, whose translator does not
        // recognize this test's unshaded UDTValue.
        Map<String, Field> translated = getFirstRawChange(new TableName("ks", "field_names_table"))
                .getCell("v").getUDT();

        assertEquals(Arrays.asList(names), new ArrayList<>(translated.keySet()));
        for (int i = 0; i < names.length; i++) {
            assertEquals(100 + i, translated.get(names[i]).getInt().intValue(), names[i]);
        }
    }
}
