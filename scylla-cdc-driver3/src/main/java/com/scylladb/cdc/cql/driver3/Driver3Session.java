package com.scylladb.cdc.cql.driver3;

import com.datastax.driver.core.*;
import com.datastax.driver.core.policies.DCAwareRoundRobinPolicy;
import com.datastax.driver.core.policies.EC2MultiRegionAddressTranslator;
import com.datastax.driver.core.policies.RackAwareRoundRobinPolicy;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.TokenAwarePolicy;
import com.scylladb.cdc.cql.CQLConfiguration;
import com.scylladb.cdc.cql.SslConfig;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.util.ReferenceCountUtil;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManagerFactory;
import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.UnrecoverableKeyException;
import java.security.cert.CertificateException;

public class Driver3Session implements AutoCloseable {
    private final Cluster driverCluster;
    private final Session driverSession;
    private final ConsistencyLevel consistencyLevel;

    private final SslContext sslContext;
    private boolean closed;

    public Driver3Session(CQLConfiguration cqlConfiguration) {
        this(cqlConfiguration, Cluster.builder());
    }

    Driver3Session(CQLConfiguration cqlConfiguration, Cluster.Builder clusterBuilder) {
        if (!cqlConfiguration.getClientRoutes().isEmpty()) {
            throw new UnsupportedOperationException(
                    "Client routes are not supported by scylla-cdc-driver3; use scylla-cdc-driver4");
        }
        clusterBuilder.withProtocolVersion(ProtocolVersion.NEWEST_SUPPORTED);
        clusterBuilder = clusterBuilder
            .withPort(cqlConfiguration.defaultPort)
            .addContactPointsWithPorts(cqlConfiguration.contactPoints);

        if (cqlConfiguration.getAddressTranslator() == CQLConfiguration.AddressTranslatorType.EC2_MULTI_REGION) {
            clusterBuilder = clusterBuilder.withAddressTranslator(new EC2MultiRegionAddressTranslator());
        }

        PoolingOptions poolingOptions = new PoolingOptions();
        if (cqlConfiguration.poolingMaxQueueSize != null) {
            poolingOptions.setMaxQueueSize(cqlConfiguration.poolingMaxQueueSize);
        }
        if (cqlConfiguration.poolingMaxRequestsPerConnectionLocal != null) {
            poolingOptions.setMaxRequestsPerConnection(HostDistance.LOCAL, cqlConfiguration.poolingMaxRequestsPerConnectionLocal);
        }
        if (cqlConfiguration.maxPoolLocal != null) {
            poolingOptions.setMaxConnectionsPerHost(HostDistance.LOCAL, cqlConfiguration.maxPoolLocal);
        }
        if (cqlConfiguration.corePoolLocal != null) {
            poolingOptions.setCoreConnectionsPerHost(HostDistance.LOCAL, cqlConfiguration.corePoolLocal);
        }
        if (cqlConfiguration.poolTimeoutMillis != null) {
            poolingOptions.setPoolTimeoutMillis(cqlConfiguration.poolTimeoutMillis);
        }
        clusterBuilder.withPoolingOptions(poolingOptions);


        // Deliberately set the protocol version to V4,
        // as V5 implements returning a metadata id (schema id)
        // per each page. Our implementation of Driver3WorkerCQL
        // relies on the fact that the metadata will not change
        // during a single PreparedStatement.
        //
        // See Driver3WorkerCQL, Driver3SchemaFactory,
        // Driver3WorkerCQLIT#testPreparedStatementSameSchemaBetweenPages
        // and Driver3WorkerCQLIT#testPreparedStatementOldSchemaAfterAlter
        // for more context.
        clusterBuilder = clusterBuilder.withProtocolVersion(ProtocolVersion.V4);
        String user = cqlConfiguration.user, password = cqlConfiguration.password;
        if (user != null && password != null) {
            clusterBuilder = clusterBuilder.withCredentials(user, password);
        }

        TokenAwarePolicy.ReplicaOrdering replicaOrdering;
        switch (cqlConfiguration.getReplicaOrdering()) {
            case NEUTRAL:
                replicaOrdering = TokenAwarePolicy.ReplicaOrdering.NEUTRAL;
                break;
            case TOPOLOGICAL:
                replicaOrdering = TokenAwarePolicy.ReplicaOrdering.TOPOLOGICAL;
                break;
            default:
                replicaOrdering = TokenAwarePolicy.ReplicaOrdering.RANDOM;
                break;
        }

        if (cqlConfiguration.getLocalRackName() != null) {
            RackAwareRoundRobinPolicy.Builder builder = RackAwareRoundRobinPolicy.builder().withLocalRack(cqlConfiguration.getLocalRackName());
            if (cqlConfiguration.getLocalDCName() != null) {
                builder = builder.withLocalDc(cqlConfiguration.getLocalDCName());
            }
            clusterBuilder = clusterBuilder.withLoadBalancingPolicy(
                new TokenAwarePolicy(builder.build(), replicaOrdering)
            );
        } else if (cqlConfiguration.getLocalDCName() != null) {
            clusterBuilder = clusterBuilder.withLoadBalancingPolicy(
                new TokenAwarePolicy(DCAwareRoundRobinPolicy.builder().withLocalDc(cqlConfiguration.getLocalDCName()).build(), replicaOrdering)
            );
        } else {
            clusterBuilder = clusterBuilder.withLoadBalancingPolicy(
                new TokenAwarePolicy(new RoundRobinPolicy(), replicaOrdering)
            );
        }

        if (cqlConfiguration.queryOptionsFetchSize > 0) {
            QueryOptions queryOptions = new QueryOptions();
            queryOptions.setFetchSize(cqlConfiguration.queryOptionsFetchSize);
            clusterBuilder = clusterBuilder.withQueryOptions(queryOptions);
        }

        switch (cqlConfiguration.getConsistencyLevel()) {
            case ONE:
                consistencyLevel = ConsistencyLevel.ONE;
                break;
            case TWO:
                consistencyLevel = ConsistencyLevel.TWO;
                break;
            case THREE:
                consistencyLevel = ConsistencyLevel.THREE;
                break;
            case QUORUM:
                consistencyLevel = ConsistencyLevel.QUORUM;
                break;
            case ALL:
                consistencyLevel = ConsistencyLevel.ALL;
                break;
            case LOCAL_QUORUM:
                consistencyLevel = ConsistencyLevel.LOCAL_QUORUM;
                break;
            case LOCAL_ONE:
                consistencyLevel = ConsistencyLevel.LOCAL_ONE;
                break;
            default:
                throw new IllegalStateException("Unsupported consistency level: " + cqlConfiguration.getConsistencyLevel());
        }

        sslContext = cqlConfiguration.sslConfig == null ? null : createSslContext(cqlConfiguration.sslConfig);
        Cluster cluster = null;
        try {
            if (sslContext != null) {
                clusterBuilder.withSSL(new RemoteEndpointAwareNettySSLOptions(sslContext));
            }
            cluster = clusterBuilder.build();
            driverSession = cluster.connect();
            driverCluster = cluster;
        } catch (RuntimeException | Error e) {
            try {
                if (cluster != null) {
                    cluster.close();
                }
            } catch (RuntimeException | Error cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            } finally {
                ReferenceCountUtil.release(sslContext);
            }
            throw e;
        }
    }

    protected Session getDriverSession() {
        return driverSession;
    }

    protected ConsistencyLevel getConsistencyLevel() {
        return consistencyLevel;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        Throwable closeFailure = null;
        try {
            driverSession.close();
        } catch (RuntimeException | Error e) {
            closeFailure = e;
            throw e;
        } finally {
            try {
                driverCluster.close();
            } catch (RuntimeException | Error e) {
                if (closeFailure != null) {
                    closeFailure.addSuppressed(e);
                } else {
                    throw e;
                }
            } finally {
                // Engines own separate references; release ours after driver shutdown.
                ReferenceCountUtil.release(sslContext);
            }
        }
    }

    private SslContext createSslContext(SslConfig sslConfig) {
        final SslContextBuilder sslContextBuilder = createSslContextBuilder(sslConfig);
        System.out.println(sslConfig.getClass().getProtectionDomain().getCodeSource().getLocation());
        if (sslConfig.trustStorePath != null) {
            final KeyStore trustKeyStore = createKeyStore(sslConfig.trustStorePath, sslConfig.trustStorePassword);

            final TrustManagerFactory trustManagerFactory;
            try {
                trustManagerFactory =
                        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                trustManagerFactory.init(trustKeyStore);
            } catch (NoSuchAlgorithmException e) {
                throw new RuntimeException("Exception while creating TrustManagerFactory", e);
            } catch (KeyStoreException e) {
                throw new RuntimeException("Exception while calling TrustManagerFactory.init()", e);
            }
            sslContextBuilder.trustManager(trustManagerFactory);
        }

        if (sslConfig.keyStorePath != null) {
            final KeyStore keyStore = createKeyStore(sslConfig.keyStorePath, sslConfig.keyStorePassword);

            final KeyManagerFactory keyManagerFactory;
            try {
                keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                keyManagerFactory.init(keyStore, sslConfig.keyStorePassword.toCharArray());
            } catch (NoSuchAlgorithmException e) {
                throw new RuntimeException("Exception while creating KeyManagerFactory", e);
            } catch (UnrecoverableKeyException | KeyStoreException e) {
                throw new RuntimeException("Exception while calling KeyManagerFactory.init()", e);
            }
            sslContextBuilder.keyManager(keyManagerFactory);
        }

        if (sslConfig.cipherSuites.size() > 0) {
            sslContextBuilder.ciphers(sslConfig.cipherSuites);
        }

        if (sslConfig.certPath != null && sslConfig.privateKeyPath != null) {
            try {
                sslContextBuilder.keyManager(new BufferedInputStream(new FileInputStream(sslConfig.certPath)),
                        new BufferedInputStream(new FileInputStream(sslConfig.privateKeyPath)));
            } catch (IllegalArgumentException e) {
                throw new RuntimeException(String.format("Invalid certificate or private key: %s", e.getMessage()));
            } catch (FileNotFoundException e) {
                throw new RuntimeException("Invalid certificate or private key file path", e);
            }
        } else if ((sslConfig.certPath == null) != (sslConfig.privateKeyPath == null)) {
            throw new RuntimeException(String.format("%s cannot be set without %s and vice-versa: %s is not set",
                    "scylla.ssl.openssl.keyCertChain", "scylla.ssl.openssl.privateKey",
                    (sslConfig.certPath == null) ? "scylla.ssl.openssl.keyCertChain" : "scylla.ssl.openssl.privateKey"));
        }

        final SslContext context;
        try {
            context = sslContextBuilder.build();
        } catch (SSLException e) {
            throw new RuntimeException(e);
        }
        return context;
    }

    static SslContextBuilder createSslContextBuilder(SslConfig sslConfig) {
        SslContextBuilder builder = SslContextBuilder.forClient();
        if (sslConfig.sslProviderString != null) {
            builder.sslProvider(SslProvider.valueOf(sslConfig.sslProviderString));
        }
        return builder;
    }

    private KeyStore createKeyStore(String path, String password) {
        KeyStore keyStore;
        try {
            keyStore = KeyStore.getInstance("JKS");
            try (InputStream inputStream = Files.newInputStream(Paths.get(path))) {
                keyStore.load(inputStream, password.toCharArray());
            } catch (IOException e) {
                throw new RuntimeException("Exception while reading keystore", e);
            } catch (CertificateException | NoSuchAlgorithmException e) {
                throw new RuntimeException("Exception while loading keystore", e);
            }
        } catch (KeyStoreException e) {
            throw new RuntimeException("Exception while creating keystore", e);
        }
        return keyStore;
    }
}
