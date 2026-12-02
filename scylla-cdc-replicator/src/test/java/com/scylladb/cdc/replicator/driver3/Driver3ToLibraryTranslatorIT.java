package com.scylladb.cdc.replicator.driver3;

import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.scylladb.cdc.model.worker.ChangeSchema;
import com.scylladb.cdc.model.worker.cql.Field;
import com.scylladb.cdc.replicator.BaseScyllaIntegrationTest;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Driver3ToLibraryTranslatorIT extends BaseScyllaIntegrationTest {
    @Test
    public void preservesRawUdtFieldNames() {
        String[] names = {"MyField", "myfield", "select", "a\"b", "\"field\"", "field"};
        Map<String, ChangeSchema.DataType> fields = new LinkedHashMap<>();
        for (String name : names) {
            fields.put(name, new ChangeSchema.DataType(ChangeSchema.CqlType.INT));
        }
        String definitions = fields.keySet().stream()
                .map(name -> Metadata.quote(name) + " int").collect(Collectors.joining(", "));
        driverSessionSrc.execute("CREATE TYPE ks.field_names (" + definitions + ")");
        UserType driverType = driverClusterSrc.getMetadata().getKeyspace("ks").getUserType("field_names");
        UDTValue value = driverType.newValue();
        for (int i = 0; i < names.length; i++) {
            value.setInt(i, 100 + i);
        }
        ChangeSchema.DataType libraryType = new ChangeSchema.DataType(ChangeSchema.CqlType.UDT,
                new ChangeSchema.DataType.UdtType(fields, "ks", "field_names"), true);

        Map<?, ?> translated = (Map<?, ?>) Driver3ToLibraryTranslator.translate(value, libraryType);

        assertEquals(fields.keySet(), translated.keySet());
        for (int i = 0; i < names.length; i++) {
            assertEquals(100 + i, ((Field) translated.get(names[i])).getInt().intValue(), names[i]);
        }
    }
}
