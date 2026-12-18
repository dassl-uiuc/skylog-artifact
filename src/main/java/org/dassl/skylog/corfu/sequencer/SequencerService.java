package org.dassl.skylog.corfu.sequencer;

import io.grpc.stub.StreamObserver;
import org.dassl.skylog.corfu.proto.ActivateRequest;
import org.dassl.skylog.corfu.proto.SequencerGrpc;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.proto.TailQuery;
import org.dassl.skylog.corfu.proto.TailReply;
import org.dassl.skylog.corfu.proto.TokenRequest;
import org.dassl.skylog.corfu.proto.TokenReply;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Corfu's sequencer: hands out the next global log position.
 *
 * <p>Deliberately just an {@link AtomicLong}. In the paper the sequencer is an optimisation to
 * avoid contention, not a source of durability -- it holds no state that cannot be rebuilt by
 * asking the replicas for their tails, which is what {@link #activate} does after a
 * reconfiguration. It is also a single point of failure, and that is a property of Corfu rather
 * than a gap in this implementation.
 *
 * <p>A process runs in every cloud; the layout names which one is active at the current epoch.
 * Keeping them all alive means a {@code move} measures the reconfiguration protocol rather than
 * JVM startup.
 */
public class SequencerService extends SequencerGrpc.SequencerImplBase {

    private static final Logger LOGGER = LoggerFactory.getLogger(SequencerService.class);

    private final AtomicLong nextPosition = new AtomicLong(0);

    /**
     * Requests below this epoch are refused. Set by {@link #activate} during reconfiguration so
     * a sequencer that has been superseded stops issuing positions that no replica would accept.
     */
    private volatile long epoch;

    public SequencerService(long initialEpoch, long initialTail) {
        this.epoch = initialEpoch;
        this.nextPosition.set(initialTail);
    }

    @Override
    public void nextToken(TokenRequest request, StreamObserver<TokenReply> observer) {
        TokenReply.Builder reply = TokenReply.newBuilder().setEpoch(epoch);
        if (request.getEpoch() < epoch) {
            // The client is on a stale layout. It must refresh before it can make progress;
            // handing out a position now would only produce a write every replica rejects.
            reply.setStatus(Status.ERR_WRONG_EPOCH);
        } else {
            reply.setStatus(Status.OK).setPosition(nextPosition.getAndIncrement());
        }
        observer.onNext(reply.build());
        observer.onCompleted();
    }

    @Override
    public void queryTail(TailQuery request, StreamObserver<TailReply> observer) {
        observer.onNext(TailReply.newBuilder()
                .setStatus(request.getEpoch() < epoch ? Status.ERR_WRONG_EPOCH : Status.OK)
                .setEpoch(epoch)
                .setTail(nextPosition.get())
                .build());
        observer.onCompleted();
    }

    /**
     * Installs a recovered counter at a new epoch.
     *
     * <p>Called by the admin during reconfiguration, after every replica has been sealed and
     * their tails collected. Any position handed out before the seal but never written becomes a
     * hole, which readers fill -- that is the expected Corfu behaviour, not a leak.
     */
    @Override
    public void activate(ActivateRequest request, StreamObserver<TailReply> observer) {
        TailReply.Builder reply = TailReply.newBuilder();
        synchronized (this) {
            if (request.getNewEpoch() < epoch) {
                reply.setStatus(Status.ERR_WRONG_EPOCH);
            } else {
                epoch = request.getNewEpoch();
                nextPosition.set(request.getTail());
                LOGGER.info("sequencer activated at epoch {} with tail {}",
                        request.getNewEpoch(), request.getTail());
                reply.setStatus(Status.OK);
            }
        }
        observer.onNext(reply.setEpoch(epoch).setTail(nextPosition.get()).build());
        observer.onCompleted();
    }

    public long epoch() {
        return epoch;
    }

    public long tail() {
        return nextPosition.get();
    }
}
