package com.scylladb.cdc.replicator;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.exceptions.SyntaxError;
import com.scylladb.cdc.cql.driver3.Driver3Session;
import com.scylladb.cdc.cql.driver3.Driver3WorkerCQL;
import com.scylladb.cdc.lib.CDCConsumer;
import net.sourceforge.argparse4j.inf.Namespace;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MainStartupTestIT extends BaseScyllaIntegrationTest {
    @Test
    @Timeout(45)
    public void laterHandlerFailureReleasesEarlierConsumer() throws Exception {
        driverSessionSrc.execute("CREATE TABLE ks.handler_started (pk int PRIMARY KEY, v int) WITH cdc = {'enabled': true}");
        driverSessionDst.execute("CREATE TABLE ks.handler_started (pk int PRIMARY KEY, v int)");
        // A PK-only destination produces UPDATE without SET, failing handler preparation with SyntaxError.
        driverSessionDst.execute("CREATE TABLE ks.handler_broken (pk int PRIMARY KEY)");
        assertStartupFailure("handler", "STARTUP_HANDLER_FAILURE");
    }

    @Test
    @Timeout(45)
    public void laterValidationFailureReleasesBuiltConsumer() throws Exception {
        driverSessionSrc.execute("CREATE TABLE ks.validation_started (pk int PRIMARY KEY, v int) WITH cdc = {'enabled': true}");
        driverSessionDst.execute("CREATE TABLE ks.validation_started (pk int PRIMARY KEY, v int)");
        // Handler preparation succeeds, but the source lacks CDC and fails consumer.validate().
        driverSessionSrc.execute("CREATE TABLE ks.validation_broken (pk int PRIMARY KEY, v int)");
        driverSessionDst.execute("CREATE TABLE ks.validation_broken (pk int PRIMARY KEY, v int)");
        assertStartupFailure("validation", "STARTUP_VALIDATION_FAILURE");
    }

    private void assertStartupFailure(String scenario, String marker) throws Exception {
        Path output = Files.createTempFile("replicator-startup-", ".log");
        try (AutoCloseable outputCleanup = () -> Files.deleteIfExists(output)) {
            Process process = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                    MainStartupTestIT.class.getName(), hostnameSrc, Integer.toString(portSrc),
                    hostnameDst, Integer.toString(portDst), scenario)
                    .redirectErrorStream(true).redirectOutput(output.toFile()).start();
            try (AutoCloseable processCleanup = () -> {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Replicator child did not terminate");
                }
            }) {
                boolean exited = process.waitFor(25, TimeUnit.SECONDS);
                String log = Files.readString(output);
                assertTrue(exited, "Replicator retained a consumer after startup failure:\n" + log);
                assertEquals(1, process.exitValue(), log);
                assertTrue(log.contains(marker), log);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String scenario = args[4];
        Namespace arguments = Main.argumentParser().parseArgs(new String[]{
                "-k", "ks", "-t", scenario + "_started," + scenario + "_broken", "-s", args[0], "-d", args[2]});
        List<Object> sourceSessions = new ArrayList<>();
        // Observe real sessions without adding a lifecycle accessor to the production API.
        Field sessionField = Driver3Session.class.getDeclaredField("driverSession");
        sessionField.setAccessible(true);
        try (Cluster destination = Cluster.builder()
                .addContactPointsWithPorts(new InetSocketAddress(args[2], Integer.parseInt(args[3]))).build()) {
            AtomicInteger builds = new AtomicInteger();
            try {
                Main.startReplicator(Main.Mode.DELTA, arguments, destination,
                        () -> {
                            builds.incrementAndGet();
                            return CDCConsumer.builder().addContactPoint(args[0], Integer.parseInt(args[1]))
                                    .withWorkerCQLProvider(session -> {
                                        try {
                                            sourceSessions.add(sessionField.get(session));
                                        } catch (IllegalAccessException ex) {
                                            throw new AssertionError(ex);
                                        }
                                        return new Driver3WorkerCQL(session);
                                    });
                        });
            } catch (SyntaxError ex) {
                assertEquals("handler", scenario);
                assertEquals(2, builds.get());
                assertClosed(sourceSessions, sessionField.getType(), 1);
                System.err.println("STARTUP_HANDLER_FAILURE");
                throw ex;
            } catch (ReplicatorValidationException ex) {
                assertEquals("validation", scenario);
                assertEquals(2, builds.get());
                assertTrue(ex.getMessage().startsWith("Validation error of the source table:"));
                assertClosed(sourceSessions, sessionField.getType(), 2);
                System.err.println("STARTUP_VALIDATION_FAILURE");
                throw ex;
            }
        }
    }

    private static void assertClosed(List<Object> sourceSessions, Class<?> sessionType, int expectedCount)
            throws ReflectiveOperationException {
        assertEquals(expectedCount, sourceSessions.size());
        // Use the declared interface: packaged builds relocate the source driver, and its implementation is private.
        Method isSessionClosed = sessionType.getMethod("isClosed");
        Method getCluster = sessionType.getMethod("getCluster");
        Method isClusterClosed = getCluster.getReturnType().getMethod("isClosed");
        for (Object session : sourceSessions) {
            assertTrue((Boolean) isSessionClosed.invoke(session), "Built consumer source session remains open");
            assertTrue((Boolean) isClusterClosed.invoke(getCluster.invoke(session)),
                    "Built consumer source cluster remains open");
        }
    }
}
