package sis4.api;

import io.grpc.ForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import sis4.obs.Metrics;

/** Per-method request counters by status code and a latency histogram (server-side handling time). */
public final class RpcMetricsInterceptor implements ServerInterceptor {
    private final Metrics metrics;
    public RpcMetricsInterceptor(Metrics metrics) { this.metrics = metrics; }

    @Override
    public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
        final String method = call.getMethodDescriptor().getBareMethodName();
        final long t0 = System.nanoTime();
        ServerCall<Q, R> wrapped = new ForwardingServerCall.SimpleForwardingServerCall<>(call) {
            @Override public void close(Status status, Metadata trailers) {
                metrics.inc("sis4_rpc_total{method=\"" + method + "\",code=\"" + status.getCode() + "\"}");
                metrics.histogram("sis4_rpc_latency_ms{method=\"" + method + "\"}").observeMs((System.nanoTime() - t0) / 1e6);
                super.close(status, trailers);
            }
        };
        return next.startCall(wrapped, headers);
    }
}
