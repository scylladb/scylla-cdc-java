package com.scylladb.cdc.cql.driver3;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;

import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.TypeCodec;
import com.scylladb.cdc.model.worker.ChangeSchema;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class Driver3FieldTest {
    private static final ChangeSchema.DataType BLOB = new ChangeSchema.DataType(ChangeSchema.CqlType.BLOB);

    @Test
    void formatsOnlyRemainingBytesWithoutChangingBufferState() {
        ByteBuffer buffer = ByteBuffer.wrap(new byte[] {0x11, 0x22, (byte) 0xAB, 0x33});
        buffer.position(1).limit(3).mark();

        assertEquals("22AB", new Driver3Field(BLOB, buffer).toString());
        assertEquals(1, buffer.position());
        assertEquals(3, buffer.limit());
        buffer.reset();
        assertEquals(1, buffer.position());

        ByteBuffer slice = buffer.slice();
        slice.position(1);
        assertEquals("AB", new Driver3Field(BLOB, slice).toString());
        assertEquals(1, slice.position());
    }

    @Test
    void formatsReadOnlyDirectAndEmptyBuffers() {
        ByteBuffer buffer = ByteBuffer.wrap(new byte[] {0x11, (byte) 0xFF, 0x33});
        buffer.position(1).limit(2);
        assertEquals("FF", new Driver3Field(BLOB, buffer.asReadOnlyBuffer()).toString());

        ByteBuffer direct = ByteBuffer.allocateDirect(3);
        direct.put(new byte[] {0x11, (byte) 0xFE, 0x33});
        direct.position(1).limit(2);
        assertEquals("FE", new Driver3Field(BLOB, direct).toString());
        assertEquals(1, direct.position());

        buffer.position(buffer.limit());
        assertEquals("", new Driver3Field(BLOB, buffer).toString());
    }

    @Test
    void decodedBlobCollectionDoesNotRepeatItsSerializedBackingArray() {
        TypeCodec<List<ByteBuffer>> codec = TypeCodec.list(TypeCodec.blob());
        List<ByteBuffer> blobs = Collections.nCopies(1000, ByteBuffer.wrap(new byte[] {(byte) 0xAB}));
        ByteBuffer serialized = codec.serialize(blobs, ProtocolVersion.V4);
        List<ByteBuffer> decoded = codec.deserialize(serialized, ProtocolVersion.V4);
        ChangeSchema.DataType listType = ChangeSchema.DataType.list(BLOB, true);
        Object translated = Driver3ToLibraryTranslator.translate(decoded, listType);

        assertEquals(Collections.nCopies(1000, "AB").toString(), new Driver3Field(listType, translated).toString());
    }
}
