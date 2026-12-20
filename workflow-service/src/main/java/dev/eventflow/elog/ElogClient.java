package dev.eventflow.elog;

import io.micrometer.core.instrument.MeterRegistry;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

public final class ElogClient implements AutoCloseable {
    private final ChannelPool channels = new ChannelPool();
    private final ElogProducer producer;
    private final PartitionReader reader;

    public ElogClient(List<Endpoint> seeds) {
        this(seeds, Clock.systemUTC(), Duration.ofSeconds(10), Duration.ofSeconds(3));
    }

    public ElogClient(List<Endpoint> seeds, MeterRegistry meters) {
        this(seeds, Clock.systemUTC(), Duration.ofSeconds(10), Duration.ofSeconds(3),
                counter(meters, "eventflow.commands.published"), counter(meters, "eventflow.elog.rpc.retries"));
    }

    ElogClient(List<Endpoint> seeds, Clock clock, Duration deliveryTimeout, Duration readTimeout) {
        this(seeds, clock, deliveryTimeout, readTimeout, () -> {}, () -> {});
    }

    private ElogClient(List<Endpoint> seeds, Clock clock, Duration deliveryTimeout, Duration readTimeout,
                       Runnable published, Runnable retried) {
        var controller = new ControllerClient(channels, seeds);
        var metadata = new TopicMetadata(controller);
        producer = new ElogProducer(channels, controller, metadata, clock, deliveryTimeout, published, retried);
        reader = new PartitionReader(channels, metadata, readTimeout, retried);
    }

    private static Runnable counter(MeterRegistry meters, String name) {
        return meters.counter(name)::increment;
    }

    public ElogProducer producer() {
        return producer;
    }

    public PartitionReader reader() {
        return reader;
    }

    @Override
    public void close() {
        channels.close();
    }
}
