package dev.eventflow.elog;

import com.google.protobuf.ByteString;
import elog.pb.BrokerGrpc;
import elog.pb.ControllerGrpc;
import elog.pb.Elog.*;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static dev.eventflow.elog.ElogException.Kind.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ElogClientTest {
    private static final UUID CASE_ID = UUID.fromString("74adb184-2e88-44d6-a993-1954e980c8ba");
    private static final byte[] JSON = "{}".getBytes(StandardCharsets.UTF_8);
    private static final int PARTITION = ElogProducer.partitionFor(CASE_ID.toString(), 3);
    private final List<Server> servers = new ArrayList<>();
    private final List<ProduceRequest> writes = new CopyOnWriteArrayList<>();
    private final AtomicInteger metadataCalls = new AtomicInteger();
    private final AtomicInteger allocatedIds = new AtomicInteger();
    private final AtomicInteger epoch = new AtomicInteger(3);

    private Endpoint server;
    private ElogClient client;
    private volatile Function<ProduceRequest, ProduceResponse> produce = request ->
            committed(request.getBaseSequence(), request.getBaseSequence() + 1);
    private volatile Function<FetchRequest, FetchResponse> fetch = request -> FetchResponse.newBuilder()
            .setLeaderEpoch(epoch.get()).setHighWatermark(8).setLogEndOffset(8).build();
    private volatile BiConsumer<MetadataRequest, StreamObserver<MetadataResponse>> getMetadata =
            (request, response) -> answer(response, metadataResponse());

    @BeforeEach
    void startGrpc() throws IOException {
        var grpc = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new ControllerGrpc.ControllerImplBase() {
                    @Override
                    public void getMetadata(MetadataRequest request, StreamObserver<MetadataResponse> response) {
                        metadataCalls.incrementAndGet();
                        ElogClientTest.this.getMetadata.accept(request, response);
                    }

                    @Override
                    public void initProducerId(InitProducerIdRequest request, StreamObserver<InitProducerIdResponse> out) {
                        answer(out, InitProducerIdResponse.newBuilder().setProducerId(50 + allocatedIds.incrementAndGet()).build());
                    }
                })
                .addService(new BrokerGrpc.BrokerImplBase() {
                    @Override
                    public void produce(ProduceRequest request, StreamObserver<ProduceResponse> response) {
                        writes.add(request);
                        answer(response, ElogClientTest.this.produce.apply(request));
                    }

                    @Override
                    public void fetch(FetchRequest request, StreamObserver<FetchResponse> response) {
                        try {
                            answer(response, ElogClientTest.this.fetch.apply(request));
                        } catch (io.grpc.StatusRuntimeException ex) {
                            response.onError(ex);
                        }
                    }

                    @Override
                    public void listOffsets(ListOffsetsRequest request, StreamObserver<ListOffsetsResponse> response) {
                        answer(response, ListOffsetsResponse.newBuilder().setLeaderEpoch(epoch.get())
                                .setLogStartOffset(0).setHighWatermark(8).setLogEndOffset(9).build());
                    }
                }).build().start();
        servers.add(grpc);
        server = new Endpoint("127.0.0.1", grpc.getPort());
        client = new ElogClient(List.of(server), Clock.systemUTC(), Duration.ofSeconds(3), Duration.ofSeconds(3));
    }

    @AfterEach
    void stopGrpc() throws InterruptedException {
        client.close();
        for (Server grpc : servers) {
            grpc.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void refreshesStaleMetadataAndKeepsStableProducerIdentity() {
        produce = request -> {
            if (writes.size() == 1) {
                epoch.incrementAndGet();
                return ProduceResponse.newBuilder().setCode(Code.FENCED_LEADER_EPOCH).build();
            }
            return committed(7, 8);
        };
        assertThat(client.producer().publish(CASE_ID, JSON))
                .isEqualTo(new ElogProducer.Acknowledgement(PARTITION, 7, 8));

        ProduceRequest first = writes.get(0);
        assertThat(first.getAcks()).isEqualTo(-1);
        assertThat(first.getProducerId()).isEqualTo(51);
        assertThat(first.getBaseSequence()).isZero();
        assertThat(first.getRecords(0).getKey().toStringUtf8()).isEqualTo(CASE_ID.toString());
        assertThat(writes.get(1)).isEqualTo(first.toBuilder().setLeaderEpoch(4).build());
        assertThat(metadataCalls).hasValue(2);

        client.producer().publish(CASE_ID, JSON);
        assertThat(writes.get(2).getBaseSequence()).isEqualTo(1);
        assertThat(metadataCalls).hasValue(2);
        assertThat(allocatedIds).hasValue(1);
    }

    @Test
    void followsControllerHintAndRotatesPastTransportFailure() throws IOException {
        var redirect = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new ControllerGrpc.ControllerImplBase() {
                    @Override
                    public void getMetadata(MetadataRequest request, StreamObserver<MetadataResponse> response) {
                        answer(response, MetadataResponse.newBuilder().setCode(Code.NOT_CONTROLLER)
                                .setLeaderHint(address()).build());
                    }
                }).build().start();
        var unavailable = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new ControllerGrpc.ControllerImplBase() {
                    @Override
                    public void getMetadata(MetadataRequest request, StreamObserver<MetadataResponse> response) {
                        response.onError(Status.UNAVAILABLE.asRuntimeException());
                    }
                }).build().start();
        servers.add(redirect);
        servers.add(unavailable);
        try (var redirected = new ElogClient(List.of(new Endpoint(server.host(), unavailable.getPort()),
                new Endpoint(server.host(), redirect.getPort())))) {
            assertThat(redirected.producer().publish(CASE_ID, JSON).partition()).isEqualTo(PARTITION);
        }
        assertThat(metadataCalls).hasValue(1);
        assertThat(allocatedIds).hasValue(1);
    }

    @Test
    void distinguishesUnconfirmedWritesAndPermanentBrokerRejections() {
        produce = request -> ProduceResponse.newBuilder().setCode(Code.DUPLICATE_SEQUENCE).build();
        assertKind(() -> client.producer().publish(CASE_ID, JSON), DELIVERY_UNCERTAIN);
        produce = request -> committed(7, 7);
        assertKind(() -> client.producer().publish(CASE_ID, JSON), DELIVERY_UNCERTAIN);
        produce = request -> ProduceResponse.newBuilder().setCode(Code.OUT_OF_ORDER_SEQUENCE).build();
        assertThatExceptionOfType(ElogException.class).isThrownBy(() -> client.producer().publish(CASE_ID, JSON))
                .satisfies(ex -> {
                    assertThat(ex.kind()).isEqualTo(PERMANENT);
                    assertThat(ex.code()).isEqualTo(Code.OUT_OF_ORDER_SEQUENCE);
                });
        assertThat(writes).extracting(ProduceRequest::getBaseSequence).containsExactly(0, 1, 2);
    }

    @Test
    void timesOutWithoutClaimingDelivery() {
        produce = request -> ProduceResponse.newBuilder().setCode(Code.REQUEST_TIMED_OUT).build();
        try (var impatient = new ElogClient(List.of(server), Clock.systemUTC(), Duration.ofMillis(600), Duration.ofSeconds(5))) {
            impatient.reader().listOffsets(PARTITION);
            long start = System.nanoTime();
            assertKind(() -> impatient.producer().publish(CASE_ID, JSON), DELIVERY_UNCERTAIN);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(3));
        }
        assertThat(writes).isNotEmpty().allSatisfy(request -> assertThat(request).isEqualTo(writes.getFirst()));
    }

    @Test
    void checksControllerApplicationCodeAndPayloadBeforeProducing() {
        assertThatIllegalArgumentException().isThrownBy(() -> client.producer().publish(CASE_ID, new byte[65537]));
        assertThatIllegalArgumentException().isThrownBy(() -> client.producer().publish(CASE_ID, new byte[]{(byte) 0xff}));
        assertThat(metadataCalls).hasValue(0);
        getMetadata = (request, out) -> answer(out, MetadataResponse.newBuilder().setCode(Code.INVALID_REQUEST).build());
        assertKind(() -> client.producer().publish(CASE_ID, JSON), PERMANENT);
        assertThat(allocatedIds).hasValue(0);
        assertThat(writes).isEmpty();
    }

    @Test
    void hashesUnsignedUtf8BytesWithCppSignBitMask() {
        assertThat(ElogProducer.partitionFor("k0", 3)).isEqualTo(2);
        assertThat(ElogProducer.partitionFor("k1", 3)).isEqualTo(1);
        assertThat(ElogProducer.partitionFor("k3", 3)).isZero();
        assertThat(ElogProducer.partitionFor("caf\u00e9", 31)).isEqualTo(13);
        assertThat(ElogProducer.partitionFor("\ud83d\udca1", 31)).isEqualTo(6);
        assertThat(PARTITION).isEqualTo(1);
    }

    @Test
    void readsOnlyContiguousCommittedRecords() throws IOException {
        ByteString record = firstNativeRecord();
        fetch = request -> FetchResponse.newBuilder().setLeaderEpoch(3).setHighWatermark(8)
                .setLogEndOffset(9).setRecords(record).build();
        assertThat(client.reader().listOffsets(PARTITION)).isEqualTo(new PartitionReader.Offsets(0, 8, 9));
        assertThat(client.reader().fetch(PARTITION, 7).records()).singleElement()
                .satisfies(value -> assertThat(value.offset()).isEqualTo(7));
        assertKind(() -> client.reader().fetch(PARTITION, 6), PARTITION_BLOCKED);
        assertKind(() -> client.reader().fetch((PARTITION + 1) % 3, 7), PARTITION_BLOCKED);
        fetch = request -> FetchResponse.newBuilder().setLeaderEpoch(3).setHighWatermark(7)
                .setLogEndOffset(9).setRecords(record).build();
        assertKind(() -> client.reader().fetch(PARTITION, 7), PARTITION_BLOCKED);
    }

    @Test
    void blocksEmptyFetchBelowHighWatermarkAndConfirmsOutOfRange() {
        assertThat(client.reader().fetch(PARTITION, 8).records()).isEmpty();
        assertKind(() -> client.reader().fetch(PARTITION, 7), PARTITION_BLOCKED);
        fetch = request -> FetchResponse.newBuilder().setCode(Code.OFFSET_OUT_OF_RANGE).build();
        assertThatExceptionOfType(ElogException.class).isThrownBy(() -> client.reader().fetch(PARTITION, 10))
                .satisfies(ex -> {
                    assertThat(ex.kind()).isEqualTo(PARTITION_BLOCKED);
                    assertThat(ex).hasMessageContaining("offset 10").hasMessageContaining("confirmed log bounds");
                });
        assertThat(metadataCalls).hasValue(2);
    }

    @Test
    void transientRpcFailureAfterSuspiciousFetchLeavesPartitionAvailableForRetry() throws IOException {
        var attempts = new AtomicInteger();
        fetch = request -> {
            if (attempts.incrementAndGet() == 1) {
                return belowWatermark(3, ByteString.EMPTY);
            }
            throw Status.UNAVAILABLE.asRuntimeException();
        };
        try (var shortBudget = new ElogClient(List.of(server), Clock.systemUTC(),
                Duration.ofSeconds(3), Duration.ofMillis(500))) {
            client.reader().listOffsets(PARTITION);
            shortBudget.reader().listOffsets(PARTITION);
            assertKind(() -> shortBudget.reader().fetch(PARTITION, 7), UNAVAILABLE);
            assertThat(attempts.get()).isGreaterThanOrEqualTo(2);

            ByteString record = firstNativeRecord();
            fetch = request -> belowWatermark(3, record);
            assertThat(shortBudget.reader().fetch(PARTITION, 7).records())
                    .extracting(ElogRecordDecoder.LogRecord::offset).containsExactly(7L);
        }
    }

    @Test
    void leaderChangeStartsASeparateEmptyFetchConfirmation() throws IOException {
        ByteString record = firstNativeRecord();
        var attempts = new AtomicInteger();
        fetch = request -> switch (attempts.incrementAndGet()) {
            case 1, 2 -> belowWatermark(3, ByteString.EMPTY);
            case 3 -> {
                epoch.set(4);
                yield FetchResponse.newBuilder().setCode(Code.NOT_LEADER).build();
            }
            case 4 -> belowWatermark(4, ByteString.EMPTY);
            default -> belowWatermark(4, record);
        };

        assertThat(client.reader().fetch(PARTITION, 7).records())
                .extracting(ElogRecordDecoder.LogRecord::offset).containsExactly(7L);
        assertThat(attempts).hasValue(5);
        assertThat(metadataCalls).hasValue(2);
    }

    @Test
    void countsRetriesAndOnlyConfirmedAppends() {
        var meters = new SimpleMeterRegistry();
        try (var instrumented = new ElogClient(List.of(server), meters)) {
            produce = request -> writes.size() == 1
                    ? ProduceResponse.newBuilder().setCode(Code.NOT_ENOUGH_REPLICAS).build()
                    : committed(0, 1);
            instrumented.producer().publish(CASE_ID, JSON);
            produce = request -> ProduceResponse.newBuilder().setCode(Code.DUPLICATE_SEQUENCE).build();
            assertKind(() -> instrumented.producer().publish(CASE_ID, JSON), DELIVERY_UNCERTAIN);
            assertThat(meters.get("eventflow.commands.published").counter().count()).isEqualTo(1);
            assertThat(meters.get("eventflow.elog.rpc.retries").counter().count()).isEqualTo(1);
        } finally {
            meters.close();
        }
    }

    private static ByteString firstNativeRecord() throws IOException {
        byte[] nativeBytes = ElogRecordDecoderTest.nativeFixture();
        int endFirst = ByteBuffer.wrap(nativeBytes).order(ByteOrder.LITTLE_ENDIAN).getInt() + 4;
        return ByteString.copyFrom(Arrays.copyOf(nativeBytes, endFirst));
    }

    private static FetchResponse belowWatermark(int leaderEpoch, ByteString bytes) {
        return FetchResponse.newBuilder().setLeaderEpoch(leaderEpoch).setHighWatermark(8)
                .setLogEndOffset(9).setRecords(bytes).build();
    }

    @Test
    void reusesAndShutsDownChannels() {
        var pool = new ChannelPool();
        var first = pool.channel(server);
        assertThat(pool.channel(server)).isSameAs(first);
        pool.close();
        assertThat(first.isShutdown()).isTrue();
        assertThatExceptionOfType(IllegalStateException.class).isThrownBy(() -> pool.channel(server));
    }

    private MetadataResponse metadataResponse() {
        var topic = TopicInfo.newBuilder().setName(TopicMetadata.TOPIC).setMinIsr(2);
        for (int id : List.of(2, 0, 1)) {
            topic.addPartitions(PartitionState.newBuilder().setTopic(TopicMetadata.TOPIC)
                    .setPartition(id).setMinIsr(2).addAllReplicas(List.of(1, 2, 3))
                    .setLeader(2).setLeaderEpoch(epoch.get()));
        }
        return MetadataResponse.newBuilder().addTopics(topic)
                .addBrokers(BrokerInfo.newBuilder().setId(2).setAddress(address()).setAlive(true)).build();
    }

    private String address() {
        return server.host() + ":" + server.port();
    }

    private static ProduceResponse committed(long offset, long highWatermark) {
        return ProduceResponse.newBuilder().setBaseOffset(offset).setHighWatermark(highWatermark).build();
    }

    private static <T> void answer(StreamObserver<T> observer, T message) {
        observer.onNext(message);
        observer.onCompleted();
    }

    private static void assertKind(Runnable call, ElogException.Kind kind) {
        assertThatExceptionOfType(ElogException.class).isThrownBy(call::run)
                .satisfies(ex -> assertThat(ex.kind()).isEqualTo(kind));
    }
}
