package dev.eventflow.elog;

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

    ElogClient(List<Endpoint> seeds, Clock clock, Duration deliveryTimeout, Duration readTimeout) {
        var controller = new ControllerClient(channels, seeds);
        var metadata = new TopicMetadata(controller);
        producer = new ElogProducer(channels, controller, metadata, clock, deliveryTimeout);
        reader = new PartitionReader(channels, metadata, readTimeout);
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
