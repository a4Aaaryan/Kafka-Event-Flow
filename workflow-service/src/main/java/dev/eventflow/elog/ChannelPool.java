package dev.eventflow.elog;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.HashMap;
import java.util.Map;

public final class ChannelPool implements AutoCloseable {
    private static final int MAX_INBOUND_BYTES = 4 * 1024 * 1024;
    private final Map<Endpoint, ManagedChannel> channels = new HashMap<>();
    private boolean closed;

    synchronized ManagedChannel channel(Endpoint endpoint) {
        if (closed) {
            throw new IllegalStateException("Elog channel pool is closed");
        }
        return channels.computeIfAbsent(endpoint, address ->
                ManagedChannelBuilder.forAddress(address.host(), address.port())
                        .usePlaintext()
                        .disableRetry()
                        .maxInboundMessageSize(MAX_INBOUND_BYTES)
                        .build());
    }

    @Override
    public synchronized void close() {
        closed = true;
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.clear();
    }
}
