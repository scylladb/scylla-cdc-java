package com.scylladb.cdc.replicator;

import com.datastax.driver.core.Metadata;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.scylladb.cdc.model.worker.ChangeSchema.DataType;
import com.scylladb.cdc.model.worker.ChangeSchema.CqlType;
import com.scylladb.cdc.model.worker.ChangeSchema.DataType.UdtType;
import com.scylladb.cdc.model.worker.cql.Field;
import com.scylladb.cdc.replicator.driver3.Driver3FromLibraryTranslator;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Driver3FromLibraryTranslatorTestIT extends BaseScyllaIntegrationTest {
    @Test
    public void preservesRawFieldNamesWithCollidingAndQuotedNames() {
        String typeName = "writer_field_names";
        String quotedField = "\"Value\"";
        driverSessionDst.execute("CREATE TYPE ks." + typeName
                + " (value int, \"Value\" text, " + Metadata.quote(quotedField) + " int)");
        UserType expected = driverClusterDst.getMetadata().getKeyspace("ks").getUserType(typeName);
        Driver3FromLibraryTranslator translator = new Driver3FromLibraryTranslator(driverClusterDst.getMetadata());
        DataType intType = new DataType(CqlType.INT);
        DataType textType = new DataType(CqlType.TEXT);
        Map<String, DataType> fields = new LinkedHashMap<>();
        fields.put("value", intType);
        fields.put("Value", textType);
        fields.put(quotedField, intType);
        DataType libraryType = new DataType(CqlType.UDT,
                new UdtType(fields, expected.getKeyspace(), expected.getTypeName()), true);
        Map<String, Field> values = new LinkedHashMap<>();
        values.put("value", field(42, intType));
        values.put("Value", field("uppercase field", textType));
        values.put(quotedField, field(84, intType));

        UDTValue translated = (UDTValue) translator.translate(values, libraryType);
        assertEquals(expected, translated.getType());
        assertEquals(42, translated.getInt(Metadata.quote("value")));
        assertEquals("uppercase field", translated.getString(Metadata.quote("Value")));
        assertEquals(84, translated.getInt(Metadata.quote(quotedField)));
        TypeCodec<Object> codec = translator.getTypeCodec(libraryType);
        assertEquals(translated, codec.deserialize(
                codec.serialize(translated, ProtocolVersion.NEWEST_SUPPORTED),
                ProtocolVersion.NEWEST_SUPPORTED));
    }

    private static Field field(Object value, DataType type) {
        return new Field() {
            @Override
            public Object getAsObject() {
                return value;
            }

            @Override
            public DataType getDataType() {
                return type;
            }
        };
    }

    @Test
    public void preservesRawKeyspaceAndTypeNames() {
        String[] keyspaces = {"ks", "Ks"};
        String[] names = {"addr", "Addr", "Odd\"Type"};
        try {
            for (String keyspace : keyspaces) {
                if (!keyspace.equals("ks")) {
                    driverSessionDst.execute("CREATE KEYSPACE " + Metadata.quote(keyspace)
                            + " WITH replication = {'class': 'NetworkTopologyStrategy',"
                            + " 'replication_factor': 1}");
                }
                for (String name : names) {
                    driverSessionDst.execute("CREATE TYPE " + Metadata.quote(keyspace)
                            + "." + Metadata.quote(name) + " (value int)");
                }
            }

            Metadata metadata = driverClusterDst.getMetadata();
            Driver3FromLibraryTranslator translator = new Driver3FromLibraryTranslator(metadata);
            DataType intType = new DataType(CqlType.INT);
            Field field = new Field() {
                @Override
                public Object getAsObject() {
                    return 42;
                }

                @Override
                public DataType getDataType() {
                    return intType;
                }
            };
            for (String keyspace : keyspaces) {
                for (String name : names) {
                    UserType expected = metadata.getKeyspace(Metadata.quote(keyspace))
                            .getUserType(Metadata.quote(name));
                    // Schema construction uses raw names returned by driver metadata.
                    DataType libraryType = new DataType(CqlType.UDT,
                            new UdtType(Collections.singletonMap("value", intType),
                                    expected.getKeyspace(), expected.getTypeName()), true);
                    assertEquals(expected, translator.getDriverDataType(libraryType));
                    TypeCodec<Object> codec = translator.getTypeCodec(libraryType);
                    assertEquals(expected, codec.getCqlType());
                    UDTValue translated = (UDTValue) translator.translate(
                            Collections.singletonMap("value", field), libraryType);
                    assertEquals(expected, translated.getType());
                    assertEquals(42, translated.getInt("value"));
                    assertEquals(translated, codec.deserialize(
                            codec.serialize(translated, ProtocolVersion.NEWEST_SUPPORTED),
                            ProtocolVersion.NEWEST_SUPPORTED));
                }
            }
        } finally {
            for (String keyspace : keyspaces) {
                if (!keyspace.equals("ks")) {
                    driverSessionDst.execute("DROP KEYSPACE IF EXISTS " + Metadata.quote(keyspace));
                }
            }
        }
    }
}
