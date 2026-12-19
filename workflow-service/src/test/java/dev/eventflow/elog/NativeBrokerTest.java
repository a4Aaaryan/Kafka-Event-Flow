package dev.eventflow.elog;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@EnabledIfEnvironmentVariable(named = "EVENTFLOW_NATIVE_BUILD", matches = ".+")
class NativeBrokerTest {
    private static final String CONTROLLERS = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003";
    private static final String HASH_TOPIC = "eventflow-native-hash-check";
    private final Path build = Path.of(System.getenv("EVENTFLOW_NATIVE_BUILD")).toAbsolutePath();
    private int commandNumber;
    private boolean started;

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path work;

    @Test
    void publishesReadsAndSurvivesKillingTheNativePartitionLeader() throws Exception {
        started = true;
        run("elog-cluster", "--dir=" + work.resolve("cluster"), "start");
        createTopic(TopicMetadata.TOPIC);
        createTopic(HASH_TOPIC);
        verifyNativePartitionHash();

        UUID caseId = UUID.randomUUID();
        try (var elog = new ElogClient(Endpoint.parseSeeds(CONTROLLERS))) {
            int partition = ElogProducer.partitionFor(caseId.toString(), 3);
            int originalLeader = leader(partition);
            var before = publishAndFetch(elog, caseId, "{\"marker\":\"before-failover\"}");
            assertThat(before.partition()).isEqualTo(partition);

            run("elog-cluster", "--dir=" + work.resolve("cluster"), "kill", "broker", Integer.toString(originalLeader));
            long startedRetry = System.nanoTime();
            var after = publishAndFetch(elog, caseId, "{\"marker\":\"after-failover\"}");
            Duration recovery = Duration.ofNanos(System.nanoTime() - startedRetry);
            int newLeader = leader(partition);
            assertThat(newLeader).isNotEqualTo(originalLeader);
            assertThat(after.offset()).isEqualTo(before.offset() + 1);
            assertThat(elog.reader().fetch(partition, before.offset()).records())
                    .extracting(ElogRecordDecoder.LogRecord::offset).containsExactly(before.offset(), after.offset());

            run("elog-cluster", "--dir=" + work.resolve("cluster"), "restart", "broker", Integer.toString(originalLeader));
            waitForFullIsr(TopicMetadata.TOPIC);

            String dump = admin("dump", TopicMetadata.TOPIC);
            assertThat(dump.lines()).anyMatch(line -> isDumpRecord(line, before, caseId, "before-failover"))
                    .anyMatch(line -> isDumpRecord(line, after, caseId, "after-failover"));
            System.out.printf("Native round trip partition=%d offsets=%d,%d leader=%d->%d after-kill=%dms%n",
                    partition, before.offset(), after.offset(), originalLeader, newLeader, recovery.toMillis());
        }
    }

    @AfterEach
    void stopCluster() throws Exception {
        if (started) {
            run("elog-cluster", "--dir=" + work.resolve("cluster"), "stop");
        }
    }

    private ElogProducer.Acknowledgement publishAndFetch(ElogClient elog, UUID caseId, String value) {
        var acknowledged = elog.producer().publish(caseId, value.getBytes(StandardCharsets.UTF_8));
        assertThat(elog.reader().fetch(acknowledged.partition(), acknowledged.offset()).records()).first()
                .satisfies(record -> {
                    assertThat(record.offset()).isEqualTo(acknowledged.offset());
                    assertThat(record.key()).isEqualTo(caseId.toString());
                    assertThat(record.value()).isEqualTo(value);
                });
        return acknowledged;
    }

    private void verifyNativePartitionHash() throws Exception {
        Path log = work.resolve("native-acks.csv");
        run("elog-producer", "--controllers=" + CONTROLLERS, "--topic=" + HASH_TOPIC,
                "--count=12", "--keys=12", "--acks=-1", "--ack-log=" + log);
        var acknowledgements = Files.readAllLines(log).stream().filter(line -> line.startsWith("ack,")).toList();
        assertThat(acknowledgements).hasSize(12).allSatisfy(line -> {
            String[] parts = line.split(",");
            assertThat(ElogProducer.partitionFor(parts[2], 3)).isEqualTo(Integer.parseInt(parts[3]));
        });
    }

    private static boolean isDumpRecord(String line, ElogProducer.Acknowledgement ack, UUID caseId, String marker) {
        String[] fields = line.split(",", 5);
        return fields.length == 5 && fields[0].equals(Integer.toString(ack.partition()))
                && fields[1].equals(Long.toString(ack.offset())) && fields[3].equals(caseId.toString())
                && fields[4].equals("{\"marker\":\"" + marker + "\"}");
    }

    private void createTopic(String topic) throws Exception {
        admin("create-topic", topic, "--partitions=3", "--rf=3", "--min-isr=2");
        waitForFullIsr(topic);
    }

    private void waitForFullIsr(String topic) throws Exception {
        admin("wait-ready", "--brokers=3", "--topic=" + topic, "--full-isr", "--timeout-ms=30000");
    }

    private int leader(int partition) throws Exception {
        return Integer.parseInt(admin("leader", TopicMetadata.TOPIC, Integer.toString(partition)).strip().split("\\s+")[0]);
    }

    private String admin(String... args) throws Exception {
        var arguments = new ArrayList<>(List.of("--controllers=" + CONTROLLERS));
        arguments.addAll(List.of(args));
        return run("elog-admin", arguments.toArray(String[]::new));
    }

    private String run(String binary, String... args) throws Exception {
        var command = new ArrayList<>(List.of(build.resolve(binary).toString()));
        command.addAll(List.of(args));
        Path output = work.resolve("command-" + commandNumber++ + ".log");
        var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        if (!process.waitFor(45, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("Timed out: " + command + "; see " + output);
        }
        String log = Files.readString(output);
        assertThat(process.exitValue()).as("%s output:%n%s", command, log).isZero();
        return log;
    }
}
