package dev.eventflow.elog;

import elog.pb.ControllerGrpc;
import elog.pb.Elog.Code;
import elog.pb.Elog.InitProducerIdRequest;
import elog.pb.Elog.InitProducerIdResponse;
import elog.pb.Elog.MetadataRequest;
import elog.pb.Elog.MetadataResponse;
import io.grpc.StatusRuntimeException;

import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static dev.eventflow.elog.ElogException.Kind.PERMANENT;
import static dev.eventflow.elog.ElogException.Kind.UNAVAILABLE;

final class ControllerClient {
    private final ChannelPool channels;
    private final List<Endpoint> seeds;
    private final AtomicReference<Endpoint> preferred;

    ControllerClient(ChannelPool channels, List<Endpoint> seeds) {
        this.channels = channels;
        this.seeds = List.copyOf(seeds);
        if (seeds.isEmpty()) {
            throw new IllegalArgumentException("At least one controller seed is required");
        }
        preferred = new AtomicReference<>(seeds.getFirst());
    }

    MetadataResponse metadata(String topic, RetryBudget budget) {
        var request = MetadataRequest.newBuilder().addTopics(topic).build();
        return call(budget, stub -> stub.getMetadata(request),
                MetadataResponse::getCode, MetadataResponse::getLeaderHint);
    }

    long initProducerId(RetryBudget budget) {
        var response = call(budget, stub -> stub.initProducerId(InitProducerIdRequest.getDefaultInstance()),
                InitProducerIdResponse::getCode, InitProducerIdResponse::getLeaderHint);
        if (response.getProducerId() <= 0) {
            throw new ElogException(PERMANENT, Code.OK, "Controller returned an invalid producer ID");
        }
        return response.getProducerId();
    }

    private <T> T call(RetryBudget budget, Function<ControllerGrpc.ControllerBlockingStub, T> rpc,
                       Function<T, Code> codeOf, Function<T, String> hintOf) {
        Endpoint endpoint = preferred.get();
        int seedIndex = seeds.indexOf(endpoint) + 1;
        var visitedHints = new HashSet<Endpoint>();
        visitedHints.add(endpoint);
        Code lastCode = null;
        while (budget.hasTime()) {
            Endpoint hint = null;
            Object reason;
            try {
                var stub = budget.limit(ControllerGrpc.newBlockingStub(channels.channel(endpoint)));
                T response = rpc.apply(stub);
                lastCode = codeOf.apply(response);
                reason = lastCode;
                if (lastCode == Code.OK) {
                    preferred.set(endpoint);
                    return response;
                }
                if (lastCode == Code.NOT_CONTROLLER) {
                    hint = parseHint(hintOf.apply(response));
                } else if (lastCode != Code.REQUEST_TIMED_OUT && lastCode != Code.LEADER_NOT_AVAILABLE) {
                    throw new ElogException(PERMANENT, lastCode, "Controller rejected request: " + lastCode);
                }
            } catch (StatusRuntimeException ex) {
                reason = ex.getStatus().getCode();
                if (!ElogException.retryable(ex.getStatus().getCode())) {
                    throw new ElogException(PERMANENT, null, "Controller transport: " + ex.getStatus().getCode());
                }
            }
            if (hint != null && !hint.equals(endpoint) && visitedHints.add(hint)) {
                endpoint = hint;
            } else {
                endpoint = seeds.get(seedIndex++ % seeds.size());
            }
            budget.retry("controller", reason);
        }
        throw new ElogException(UNAVAILABLE, lastCode, "Controller retry budget exhausted");
    }

    private static Endpoint parseHint(String hint) {
        try {
            return hint.isBlank() ? null : Endpoint.parse(hint);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }
}
