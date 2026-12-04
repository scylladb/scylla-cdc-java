package com.scylladb.cdc.cql.driver4;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinition;
import com.datastax.oss.driver.internal.core.cql.DefaultColumnDefinitions;
import com.datastax.oss.driver.internal.core.cql.DefaultRow;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.scylladb.cdc.model.worker.ChangeSchema;
import com.scylladb.cdc.model.worker.ChangeSchema.ColumnKind;
import com.scylladb.cdc.model.worker.ChangeSchema.CqlType;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class Driver4RawChangeTest {
    private static final ChangeSchema.DataType INT = new ChangeSchema.DataType(CqlType.INT);

    @Test
    public void testReadingUnsafeBytesLeavesTheRowIntact() {
        ColumnSpec spec = new ColumnSpec("ks", "t_scylla_cdc_log", "v", 0,
                RawType.PRIMITIVES.get(ProtocolConstants.DataType.INT));
        DefaultRow row = new DefaultRow(
                DefaultColumnDefinitions.valueOf(Collections.singletonList(new DefaultColumnDefinition(spec, AttachmentPoint.NONE))),
                Collections.singletonList(TypeCodecs.INT.encode(42, ProtocolVersion.DEFAULT)), AttachmentPoint.NONE);
        ChangeSchema.ColumnDefinition column = new ChangeSchema.ColumnDefinition("v", 0, INT, INT, ColumnKind.REGULAR);
        Driver4RawChange change = new Driver4RawChange(row, new ChangeSchema(Collections.singletonList(column)));

        // A relative read moves the position of the buffer it reads.
        assertEquals(42, change.getAsUnsafeBytes(column).getInt());
        assertEquals(42, change.getAsObject(column));
        assertEquals(4, change.getAsUnsafeBytes(column).remaining());
    }
}
