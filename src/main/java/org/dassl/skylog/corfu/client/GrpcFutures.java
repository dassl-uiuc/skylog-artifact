package org.dassl.skylog.corfu.client;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;

import java.util.concurrent.CompletableFuture;

/** Bridges gRPC's Guava {@link ListenableFuture} to the {@link CompletableFuture} the client uses. */
final class GrpcFutures {

    private GrpcFutures() {}

    /**
     * Completes exceptionally on failure. Callers on the append path must catch that and convert
     * it to a negative sentinel before it reaches the benchmark -- see {@link CorfuAppender}.
     *
     * <p>Runs the callback on the gRPC thread ({@code directExecutor}) rather than bouncing
     * through a pool: the continuations here only assemble the next request.
     */
    static <T> CompletableFuture<T> toCompletable(ListenableFuture<T> listenable) {
        CompletableFuture<T> future = new CompletableFuture<>();
        Futures.addCallback(listenable, new FutureCallback<T>() {
            @Override
            public void onSuccess(T value) {
                future.complete(value);
            }

            @Override
            public void onFailure(Throwable t) {
                future.completeExceptionally(t);
            }
        }, MoreExecutors.directExecutor());
        return future;
    }
}
