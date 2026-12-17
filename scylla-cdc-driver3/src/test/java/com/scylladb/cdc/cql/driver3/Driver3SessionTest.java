package com.scylladb.cdc.cql.driver3;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.NettySSLOptions;
import com.datastax.driver.core.SSLOptions;
import com.datastax.driver.core.Session;
import com.scylladb.cdc.cql.CQLConfiguration;
import com.scylladb.cdc.cql.SslConfig;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ReferenceCounted;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import javax.net.ssl.SSLEngine;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class Driver3SessionTest {
    private final List<TestBuilder> builders = new ArrayList<>();

    @AfterEach
    void cleanUpFailedAssertions() {
        for (TestBuilder builder : builders) {
            if (builder.cluster != null && !builder.cluster.isClosed()) {
                builder.cluster.close();
            }
            if (builder.context instanceof ReferenceCounted) {
                ReferenceCounted context = (ReferenceCounted) builder.context;
                if (context.refCnt() > 0) {
                    context.release(context.refCnt());
                }
            }
        }
    }

    @Test
    void rejectsClientRoutes() {
        CQLConfiguration configuration = CQLConfiguration.builder()
                .addContactPoint("127.0.0.1", 9042)
                .addClientRoute("conn-1", null)
                .build();
        assertThrows(UnsupportedOperationException.class, () -> new Driver3Session(configuration));
    }

    @Test
    void releasesOnlyItsOwnNativeReferenceAndClosesOnce() {
        TestBuilder builder = new TestBuilder();
        Driver3Session session = new Driver3Session(configuration("OPENSSL_REFCNT"), builder);
        SSLEngine engine = builder.context.newEngine(UnpooledByteBufAllocator.DEFAULT);
        ReferenceCounted context = (ReferenceCounted) builder.context;
        try {
            assertEquals(2, context.refCnt());
            session.close();
            assertEquals(1, context.refCnt());
            assertTrue(builder.cluster.isClosed());
            assertEquals(1, builder.sessionCloses);
            session.close();
            assertEquals(1, context.refCnt());
            assertEquals(1, builder.sessionCloses);
        } finally {
            session.close();
            ReferenceCountUtil.release(engine);
        }
        assertEquals(0, context.refCnt());
    }

    @Test
    void releasesNativeContextWhenConnectionFails() {
        TestBuilder builder = new TestBuilder();
        builder.failConnect = true;
        assertSame(builder.failure, assertThrows(IllegalStateException.class,
                () -> new Driver3Session(configuration("OPENSSL_REFCNT"), builder)));
        assertEquals(0, ((ReferenceCounted) builder.context).refCnt());
        assertTrue(builder.cluster.isClosed());
    }

    @Test
    void preservesConnectionFailureWhenClusterCloseAlsoFails() {
        TestBuilder builder = new TestBuilder();
        builder.failConnect = true;
        builder.failClusterClose = true;
        assertSame(builder.failure, assertThrows(IllegalStateException.class,
                () -> new Driver3Session(configuration("OPENSSL_REFCNT"), builder)));
        assertArrayEquals(new Throwable[] {builder.clusterCloseFailure}, builder.failure.getSuppressed());
        assertEquals(0, ((ReferenceCounted) builder.context).refCnt());
        assertTrue(builder.cluster.isClosed());
        assertEquals(1, builder.clusterCloses);
    }

    @Test
    void releasesNativeContextWhenClusterBuildFails() {
        TestBuilder builder = new TestBuilder();
        builder.failBuild = true;
        assertSame(builder.failure, assertThrows(IllegalStateException.class,
                () -> new Driver3Session(configuration("OPENSSL_REFCNT"), builder)));
        assertEquals(0, ((ReferenceCounted) builder.context).refCnt());
    }

    @Test
    void releasesNativeContextEvenWhenSessionCloseFails() {
        TestBuilder builder = new TestBuilder();
        builder.failClose = true;
        Driver3Session session = new Driver3Session(configuration("OPENSSL_REFCNT"), builder);
        assertSame(builder.failure, assertThrows(IllegalStateException.class, session::close));
        assertTrue(builder.cluster.isClosed());
        assertEquals(0, ((ReferenceCounted) builder.context).refCnt());
        session.close();
        assertEquals(1, builder.sessionCloses);
    }

    @Test
    void releasesNativeContextEvenWhenClusterCloseFails() {
        TestBuilder builder = new TestBuilder();
        builder.failClusterClose = true;
        Driver3Session session = new Driver3Session(configuration("OPENSSL_REFCNT"), builder);
        assertSame(builder.clusterCloseFailure, assertThrows(IllegalStateException.class, session::close));
        assertTrue(builder.cluster.isClosed());
        assertEquals(0, ((ReferenceCounted) builder.context).refCnt());
        session.close();
        assertEquals(1, builder.sessionCloses);
        assertEquals(1, builder.clusterCloses);
    }

    @Test
    void preservesSessionCloseFailureWhenClusterCloseAlsoFails() {
        TestBuilder builder = new TestBuilder();
        builder.failClose = true;
        builder.failClusterClose = true;
        Driver3Session session = new Driver3Session(configuration("OPENSSL_REFCNT"), builder);
        assertSame(builder.failure, assertThrows(IllegalStateException.class, session::close));
        assertArrayEquals(new Throwable[] {builder.clusterCloseFailure}, builder.failure.getSuppressed());
        assertTrue(builder.cluster.isClosed());
        assertEquals(0, ((ReferenceCounted) builder.context).refCnt());
        session.close();
        assertEquals(1, builder.sessionCloses);
        assertEquals(1, builder.clusterCloses);
    }

    @Test
    void closesJdkAndNonSslSessions() {
        for (String provider : new String[] {"JDK", null}) {
            TestBuilder builder = new TestBuilder();
            try (Driver3Session ignored = new Driver3Session(configuration(provider), builder)) {
                assertEquals(0, builder.sessionCloses);
            }
            assertEquals(1, builder.sessionCloses);
            assertTrue(builder.cluster.isClosed());
        }
    }

    private static CQLConfiguration configuration(String provider) {
        CQLConfiguration.Builder builder = CQLConfiguration.builder().addContactPoint("127.0.0.1");
        if (provider != null) {
            builder.withSslConfig(SslConfig.builder().withSslProviderString(provider).build());
        }
        return builder.build();
    }

    private class TestBuilder extends Cluster.Builder {
        private TestBuilder() {
            builders.add(this);
        }

        private final IllegalStateException failure = new IllegalStateException("test failure");
        private final IllegalStateException clusterCloseFailure = new IllegalStateException("cluster close failure");
        private SslContext context;
        private Cluster cluster;
        private boolean failBuild;
        private boolean failConnect;
        private boolean failClose;
        private boolean failClusterClose;
        private int sessionCloses;
        private int clusterCloses;

        @Override
        public Cluster.Builder withSSL(SSLOptions options) {
            try {
                Field field = NettySSLOptions.class.getDeclaredField("context");
                field.setAccessible(true);
                context = (SslContext) field.get(options);
            } catch (ReflectiveOperationException e) {
                throw new AssertionError(e);
            }
            return super.withSSL(options);
        }

        @Override
        public Cluster build() {
            if (failBuild) {
                throw failure;
            }
            cluster = new Cluster(this) {
                @Override
                public Session connect() {
                    if (failConnect) {
                        throw failure;
                    }
                    return (Session) Proxy.newProxyInstance(Session.class.getClassLoader(),
                            new Class<?>[] {Session.class}, (proxy, method, args) -> {
                                if (method.getName().equals("close")) {
                                    sessionCloses++;
                                    if (failClose) {
                                        throw failure;
                                    }
                                    return null;
                                }
                                throw new AssertionError("Unexpected session call: " + method);
                            });
                }

                @Override
                public void close() {
                    clusterCloses++;
                    if (context instanceof ReferenceCounted) {
                        assertTrue(((ReferenceCounted) context).refCnt() > 0,
                                "Context must outlive the driver cluster");
                    }
                    super.close();
                    if (failClusterClose) {
                        throw clusterCloseFailure;
                    }
                }
            };
            return cluster;
        }
    }
}
