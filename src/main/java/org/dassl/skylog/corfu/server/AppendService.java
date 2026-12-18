package org.dassl.skylog.corfu.server;

import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.dassl.skylog.corfu.proto.AppendBatchRequest;
import org.dassl.skylog.corfu.proto.AppendBatchResult;
import org.dassl.skylog.corfu.proto.AppendRequest;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.AppendUnitGrpc;
import org.dassl.skylog.corfu.proto.SealRequest;
import org.dassl.skylog.corfu.proto.SealResult;
import org.dassl.skylog.corfu.proto.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The write side of an object-storage replica set.
 *
 * <p>Registered by a server whose engine answers writes directly -- the object engine or the
 * primary-backup one. The Raft engine has no use for it: there an append is a command in the
 * replicated log, which is what orders it against a seal, and a client reaches the set through
 * Ratis rather than through this.
 *
 * <p>Both calls are asynchronous all the way down. An append does not complete until the object
 * holding it is durable, so blocking a gRPC thread for the length of a PUT would cap concurrency
 * at the size of the thread pool -- with a 25 ms PUT and 240 appends in flight, that is the
 * difference between the design working and not.
 */
public class AppendService extends AppendUnitGrpc.AppendUnitImplBase {

    private static final Logger LOGGER = LoggerFactory.getLogger(AppendService.class);

    private final AppendableEngine engine;

    public AppendService(AppendableEngine engine) {
        this.engine = engine;
    }

    /**
     * Writes one record, answering when it is durable or when it is refused.
     *
     * <p>Errors stay in the reply rather than becoming a gRPC status: a sealed epoch and a
     * write-once collision are ordinary answers here, and the client needs the winning writer's
     * identity and the commit mark that ride along with them.
     */
    @Override
    public void append(AppendRequest request, StreamObserver<AppendResult> observer) {
        engine.append(request.getEntry()).whenComplete((result, error) -> {
            if (error != null) {
                // The engine is not supposed to fail this way; anything reaching here is a bug
                // rather than a refusal, so it is reported as one and logged.
                LOGGER.warn("append at {} failed unexpectedly",
                        request.getEntry().getPosition(), error);
                observer.onNext(AppendResult.newBuilder()
                        .setStatus(Status.ERR_IO)
                        .setPosition(request.getEntry().getPosition())
                        .build());
            } else {
                observer.onNext(result);
            }
            observer.onCompleted();
        });
    }

    /**
     * Writes several records in one call, answering when all of them are durable or refused.
     *
     * <p>Each entry goes through the same engine path as a single append -- fenced, reserved,
     * buffered, stored -- so batching here changes only how records reach the server, never how
     * they are ordered or made durable. Results come back in request order, one per record,
     * because a refused position must not take its neighbours with it.
     */
    @Override
    public void appendBatch(AppendBatchRequest request,
                            StreamObserver<AppendBatchResult> observer) {
        final List<Entry> entries = request.getEntriesList();
        if (entries.isEmpty()) {
            observer.onNext(AppendBatchResult.getDefaultInstance());
            observer.onCompleted();
            return;
        }

        @SuppressWarnings("unchecked")
        CompletableFuture<AppendResult>[] pending = new CompletableFuture[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            final Entry entry = entries.get(i);
            pending[i] = engine.append(entry).exceptionally(error -> {
                LOGGER.warn("append at {} failed unexpectedly", entry.getPosition(), error);
                return AppendResult.newBuilder()
                        .setStatus(Status.ERR_IO)
                        .setPosition(entry.getPosition())
                        .build();
            });
        }

        // Completes on the last one; the whole point of batching is that these overlap, so
        // waiting on each in turn would serialize what the accumulator is trying to combine.
        CompletableFuture.allOf(pending).whenComplete((ignored, error) -> {
            AppendBatchResult.Builder reply = AppendBatchResult.newBuilder();
            for (CompletableFuture<AppendResult> f : pending) {
                reply.addResults(f.join());
            }
            observer.onNext(reply.build());
            observer.onCompleted();
        });
    }

    /**
     * Seals this set at a new epoch and reports its final marks.
     *
     * <p>Runs on the calling gRPC thread, deliberately: the seal drains in-flight uploads, and the
     * admin is waiting for exactly that. It happens once per reconfiguration, not per record.
     */
    @Override
    public void seal(SealRequest request, StreamObserver<SealResult> observer) {
        long[] marks = engine.seal(request.getNewEpoch());
        observer.onNext(SealResult.newBuilder()
                .setStatus(Status.OK)
                .setEpoch(engine.minEpoch())
                .setMaxWritten(marks[0])
                .setMaxContiguous(marks[1])
                .build());
        observer.onCompleted();
    }
}
