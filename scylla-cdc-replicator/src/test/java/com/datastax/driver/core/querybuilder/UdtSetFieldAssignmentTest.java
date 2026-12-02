package com.datastax.driver.core.querybuilder;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class UdtSetFieldAssignmentTest {
    @ParameterizedTest
    @CsvSource({
            "plain,UPDATE ks.tbl SET v.\"plain\"=42 WHERE pk=1;",
            "MyField,UPDATE ks.tbl SET v.\"MyField\"=42 WHERE pk=1;",
            "select,UPDATE ks.tbl SET v.\"select\"=42 WHERE pk=1;",
            "a\"b,UPDATE ks.tbl SET v.\"a\"\"b\"=42 WHERE pk=1;",
            "\"field\",UPDATE ks.tbl SET v.\"\"\"field\"\"\"=42 WHERE pk=1;"
    })
    public void quotesRawFieldNames(String field, String expected) {
        String query = QueryBuilder.update("ks", "tbl")
                .with(new UdtSetFieldAssignment("v", field, 42))
                .where(QueryBuilder.eq("pk", 1))
                .getQueryString();

        assertEquals(expected, query);
    }
}
