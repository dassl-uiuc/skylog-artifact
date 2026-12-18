package org.dassl.skylog.corfu.client;

import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.apache.ratis.retry.ExceptionDependentRetry;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.util.SizeInBytes;
import org.apache.ratis.util.TimeDuration;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.ReplicaSet;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Builds the Ratis group and client for a replica set. */
public final class RaftGroups {

    private RaftGroups() {}

    public static RaftGroup of(String streamId, int shardId, ReplicaSet set) {
        List<RaftPeer> peers = set.peers().stream()
                .map(p -> RaftPeer.newBuilder().setId(p.id()).setAddress(p.raftEndpoint()).build())
                .collect(Collectors.toList());
        return RaftGroup.valueOf(
                RaftGroupId.valueOf(set.raftGroupUuid(streamId, shardId)), peers);
    }

    /**
     * One client per replica set per appender, which mirrors the independent producers the
     * benchmark creates and avoids funnelling 50 threads through a single connection on a
     * high-latency path.
     *
     * <p>The retry policy is deliberately generous. When Ratis exhausts it, it does not merely
     * fail the request -- it <b>closes the client permanently</b>, and every later append gets
     * {@code AlreadyClosedException}. A single leader election at startup would otherwise take
     * out a producer thread's client for the rest of the run. Riding out a leader change here is
     * far cheaper than rebuilding, though {@link CorfuAppender} still detects a closed client and
     * rebuilds as a backstop.
     */
    public static RaftClient newClient(String streamId, int shardId, ReplicaSet set) {
        RaftProperties props = new RaftProperties();
        RaftConfigKeys.Rpc.setType(props, SupportedRpcType.GRPC);
        GrpcConfigKeys.setMessageSizeMax(props,
                SizeInBytes.valueOf(CorfuConfig.grpcMaxMessageBytes()));
        // The client's append crosses the WAN, so this is the side that actually binds.
        GrpcConfigKeys.setFlowControlWindow(props,
                SizeInBytes.valueOf(CorfuConfig.grpcFlowControlWindowBytes()));
        // Clients are pooled and shared, so each carries many concurrent appends.
        RaftClientConfigKeys.Async.setOutstandingRequestsMax(
                props, CorfuConfig.clientOutstandingMax());
        // See CorfuConfig#clientRequestTimeoutMs: at the 3 s default a stall in the log path costs
        // the whole client, not just the request.
        RaftClientConfigKeys.Rpc.setRequestTimeout(props,
                TimeDuration.valueOf(CorfuConfig.clientRequestTimeoutMs(), TimeUnit.MILLISECONDS));
        return RaftClient.newBuilder()
                .setProperties(props)
                .setRaftGroup(of(streamId, shardId, set))
                .setClientId(ClientId.randomId())
                .setRetryPolicy(ExceptionDependentRetry.newBuilder()
                        // A StateMachineException is our own considered answer -- a sealed epoch
                        // or a position outside this set. Retrying it is pure waste, and worse:
                        // exhausting the policy makes Ratis close the client, so a clean
                        // "sealed" verdict would come back as a generic failure instead.
                        .setExceptionToPolicy(StateMachineException.class, RetryPolicies.noRetry())
                        .setDefaultPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                                20, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS)))
                        .build())
                .build();
    }
}
