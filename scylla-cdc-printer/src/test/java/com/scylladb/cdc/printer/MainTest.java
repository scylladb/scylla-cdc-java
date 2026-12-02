package com.scylladb.cdc.printer;

import com.scylladb.cdc.model.worker.ChangeSchema;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MainTest {
    @Test
    void printsLongColumnNamesWithinTheFrame() {
        for (int length : new int[] {40, 41, 42, 43, 50, 53, 100}) {
            String columnName = "x".repeat(length);
            String[] lines = printCell(columnName, "v".repeat(100)).split("\\R");
            assertEquals(2, lines.length);
            String valueLabel = length < 50 ? columnName + ":" : "x".repeat(47) + "...";
            String schemaLabel = columnName + " (schema):";
            if (length > 40) {
                schemaLabel = schemaLabel.substring(0, 47) + "...";
            }
            assertTrue(lines[0].startsWith("│ " + valueLabel + " "), "value label, column name length " + length);
            assertTrue(lines[1].startsWith("│ " + schemaLabel + " "), "schema label, column name length " + length);
            for (String line : lines) {
                assertEquals(58, line.length(), "column name length " + length);
                assertTrue(line.startsWith("│ "));
                assertTrue(line.endsWith("... │"));
            }
        }
    }

    @Test
    void preservesShortColumnNamesAndValues() {
        String[] lines = printCell("value", 7).split("\\R");
        assertEquals("│ value: " + " ".repeat(46) + "7 │", lines[0]);
        assertTrue(lines[1].startsWith("│ value (schema): "));
        assertTrue(lines[1].endsWith("value, INT, REGULAR │"));
        assertEquals(58, lines[1].length());
    }

    private static String printCell(String columnName, Object value) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrintStream original = System.out;
        try (PrintStream capture = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            System.setOut(capture);
            Main.prettyPrintCell(columnName, ChangeSchema.ColumnKind.REGULAR,
                    new ChangeSchema.DataType(ChangeSchema.CqlType.INT), value, true);
        } finally {
            System.setOut(original);
        }
        return output.toString(StandardCharsets.UTF_8);
    }
}
