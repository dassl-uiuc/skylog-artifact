package org.dassl.skylog.corfu.layout;

import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Serializes a {@link Layout} to YAML and back.
 *
 * <p>YAML rather than protobuf for the same reason the rest of this repo's control plane uses it:
 * a layout is read by operators as often as by code, and being able to run
 * {@code zkCli.sh get /corfu/streams/bench-data/0/layouts/...} and understand the answer is worth
 * more here than compactness. snakeyaml is already a dependency.
 */
public final class LayoutCodec {

    private LayoutCodec() {}

    public static byte[] encode(Layout layout) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("epoch", layout.epoch());
        root.put("engine", layout.engine().name().toLowerCase());

        List<Map<String, Object>> sets = new ArrayList<>();
        for (ReplicaSet set : layout.sets()) {
            Map<String, Object> setNode = new LinkedHashMap<>();
            setNode.put("name", set.name());
            setNode.put("role", set.role().name().toLowerCase());
            setNode.put("start_position", set.startPosition());
            setNode.put("sequencer", set.sequencerEndpoint());

            List<Map<String, Object>> peers = new ArrayList<>();
            for (PeerAddress peer : set.peers()) {
                Map<String, Object> peerNode = new LinkedHashMap<>();
                peerNode.put("id", peer.id());
                peerNode.put("host", peer.host());
                peerNode.put("raft_port", peer.raftPort());
                peerNode.put("grpc_port", peer.grpcPort());
                peers.add(peerNode);
            }
            setNode.put("peers", peers);
            sets.add(setNode);
        }
        root.put("sets", sets);

        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        return new Yaml(options).dump(root).getBytes(StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    public static Layout decode(byte[] bytes) {
        Map<String, Object> root = new Yaml().load(new String(bytes, StandardCharsets.UTF_8));
        if (root == null) {
            throw new IllegalArgumentException("empty layout node");
        }
        long epoch = ((Number) root.get("epoch")).longValue();

        List<ReplicaSet> sets = new ArrayList<>();
        for (Map<String, Object> setNode : (List<Map<String, Object>>) root.get("sets")) {
            List<PeerAddress> peers = new ArrayList<>();
            for (Map<String, Object> peerNode : (List<Map<String, Object>>) setNode.get("peers")) {
                peers.add(new PeerAddress(
                        (String) peerNode.get("id"),
                        (String) peerNode.get("host"),
                        ((Number) peerNode.get("raft_port")).intValue(),
                        ((Number) peerNode.get("grpc_port")).intValue()));
            }
            sets.add(new ReplicaSet(
                    (String) setNode.get("name"),
                    ReplicaSet.Role.valueOf(((String) setNode.get("role")).toUpperCase()),
                    ((Number) setNode.getOrDefault("start_position", 0)).longValue(),
                    (String) setNode.get("sequencer"),
                    peers));
        }
        // Absent means raft: every layout written before the object engine existed is still
        // read correctly, which is what keeps an installed ZooKeeper layout working across an
        // upgrade.
        Layout.Engine engine = Layout.Engine.valueOf(
                String.valueOf(root.getOrDefault("engine", "raft")).trim().toUpperCase());
        return new Layout(epoch, engine, sets);
    }
}
