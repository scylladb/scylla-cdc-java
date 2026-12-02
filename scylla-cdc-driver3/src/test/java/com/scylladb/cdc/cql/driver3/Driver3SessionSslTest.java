package com.scylladb.cdc.cql.driver3;

import com.scylladb.cdc.cql.SslConfig;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class Driver3SessionSslTest {
    @Test
    void omittedProviderBuildsSslContext() throws SSLException {
        SslContext expected = SslContextBuilder.forClient().build();
        SslContext actual = null;
        try {
            actual = Driver3Session.createSslContextBuilder(SslConfig.builder().build()).build();
            assertEquals(expected.getClass(), actual.getClass());
        } finally {
            ReferenceCountUtil.release(actual);
            ReferenceCountUtil.release(expected);
        }
    }

    @Test
    void explicitJdkProviderIsPreserved() throws SSLException {
        SslContext context = Driver3Session.createSslContextBuilder(
                SslConfig.builder().withSslProviderString("JDK").build()).build();
        try {
            assertInstanceOf(JdkSslContext.class, context);
        } finally {
            ReferenceCountUtil.release(context);
        }
    }

    @Test
    void invalidProviderIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> Driver3Session.createSslContextBuilder(
                SslConfig.builder().withSslProviderString("invalid").build()));
    }
}
