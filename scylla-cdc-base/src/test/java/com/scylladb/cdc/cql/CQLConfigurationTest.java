package com.scylladb.cdc.cql;

import com.scylladb.cdc.cql.CQLConfiguration.AddressTranslatorType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CQLConfigurationTest {
    private static CQLConfiguration.Builder builderWithContactPoint() {
        return CQLConfiguration.builder().addContactPoint("127.0.0.1");
    }

    @Test
    public void testConsistencyDefaultsToLocalQuorum() {
        assertEquals(CQLConfiguration.ConsistencyLevel.LOCAL_QUORUM,
                builderWithContactPoint().build().getConsistencyLevel());
    }

    @ParameterizedTest
    @EnumSource(CQLConfiguration.ConsistencyLevel.class)
    public void testExplicitConsistencyIsPreserved(CQLConfiguration.ConsistencyLevel consistencyLevel) {
        assertEquals(consistencyLevel, builderWithContactPoint()
                .withConsistencyLevel(consistencyLevel).build().getConsistencyLevel());
    }

    @Test
    public void testAddressTranslatorDefaultsToNone() {
        CQLConfiguration configuration = builderWithContactPoint().build();
        assertEquals(AddressTranslatorType.NONE, configuration.getAddressTranslator());
    }

    @Test
    public void testAddressTranslatorEc2MultiRegion() {
        CQLConfiguration configuration = builderWithContactPoint()
                .withAddressTranslator(AddressTranslatorType.EC2_MULTI_REGION)
                .build();
        assertEquals(AddressTranslatorType.EC2_MULTI_REGION, configuration.getAddressTranslator());
    }

    @Test
    public void testAddressTranslatorExplicitNone() {
        CQLConfiguration configuration = builderWithContactPoint()
                .withAddressTranslator(AddressTranslatorType.EC2_MULTI_REGION)
                .withAddressTranslator(AddressTranslatorType.NONE)
                .build();
        assertEquals(AddressTranslatorType.NONE, configuration.getAddressTranslator());
    }

    @Test
    public void testAddressTranslatorRejectsNull() {
        assertThrows(NullPointerException.class,
                () -> builderWithContactPoint().withAddressTranslator(null));
    }

    @Test
    public void testClientRoutesDefaultToEmpty() {
        assertTrue(builderWithContactPoint().build().getClientRoutes().isEmpty());
    }

    @Test
    public void testClientRoutesArePreserved() {
        CQLConfiguration configuration = builderWithContactPoint()
                .addClientRoute("conn-1", "proxy.example.com")
                .addClientRoute("conn-2", null)
                .build();
        assertEquals(Arrays.asList(
                new CQLConfiguration.ClientRoute("conn-1", "proxy.example.com"),
                new CQLConfiguration.ClientRoute("conn-2")),
                configuration.getClientRoutes());
    }

    @Test
    public void testWithClientRoutesReplacesPreviousRoutes() {
        CQLConfiguration configuration = builderWithContactPoint()
                .addClientRoute("old", null)
                .withClientRoutes(Collections.singletonList(new CQLConfiguration.ClientRoute("new")))
                .build();
        assertEquals(Collections.singletonList(new CQLConfiguration.ClientRoute("new")), configuration.getClientRoutes());
    }

    @Test
    public void testClientRoutesRejectDuplicateConnectionIds() {
        assertThrows(IllegalArgumentException.class, () -> builderWithContactPoint()
                .addClientRoute("conn-1", null)
                .addClientRoute("conn-1", "other.example.com")
                .build());
    }

    @Test
    public void testClientRoutesRejectEmptyConnectionIdAndBlankOverride() {
        assertThrows(IllegalArgumentException.class, () -> new CQLConfiguration.ClientRoute(" ", null));
        assertThrows(IllegalArgumentException.class, () -> new CQLConfiguration.ClientRoute("conn-1", " "));
    }

    @Test
    public void testClientRoutesAreMutuallyExclusiveWithAddressTranslator() {
        assertThrows(IllegalArgumentException.class, () -> builderWithContactPoint()
                .withAddressTranslator(AddressTranslatorType.EC2_MULTI_REGION)
                .addClientRoute("conn-1", null)
                .build());
    }
}
