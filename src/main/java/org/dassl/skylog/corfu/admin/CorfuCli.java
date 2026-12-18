package org.dassl.skylog.corfu.admin;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

/**
 * Command-line front end to {@link CorfuAdmin}, so the benchmark scripts can drive
 * reconfiguration the same way they drive SkyLog's admin with {@code curl}.
 *
 * <pre>
 *   CorfuCli create -s bench-data -z zk:2181 --set cloud1 --sequencer h:9600 --peers ...
 *   CorfuCli dup    -s bench-data -z zk:2181 --set cloud3 --sequencer h:9600 --peers ...
 *   CorfuCli move   -s bench-data -z zk:2181
 *   CorfuCli status -s bench-data -z zk:2181
 * </pre>
 */
public final class CorfuCli {

    private CorfuCli() {}

    public static void main(String[] args) throws Exception {
        Options options = new Options();
        options.addOption("s", "stream", true, "Stream id (required)");
        options.addOption("p", "shard", true, "Shard id (default: 0)");
        options.addOption("z", "zookeeper", true, "ZooKeeper connect string (required)");
        options.addOption(null, "set", true, "Replica set name for create/dup");
        options.addOption(null, "sequencer", true, "host:port of that cloud's sequencer");
        options.addOption(null, "peers", true,
                "Comma-separated id@host:raftPort:grpcPort for the set");
        // create only: bring the whole chain up at epoch 0, so a steady-state benchmark runs
        // without a reconfiguration inside the measurement window.
        options.addOption(null, "engine", true,
                "create: storage engine for this stream -- raft (default), object, "
                        + "or primary_backup");
        options.addOption(null, "mirror-set", true, "create: also install a mirror set");
        options.addOption(null, "mirror-sequencer", true, "create: that cloud's sequencer");
        options.addOption(null, "mirror-peers", true, "create: that set's peers");
        options.addOption(null, "report", true,
                "CSV to append reconfiguration phase timings to (default: corfu_reconfig.csv)");
        options.addOption("h", "help", false, "Print this help message");

        if (args.length == 0 || "-h".equals(args[0]) || "--help".equals(args[0])) {
            printHelp(options);
            return;
        }
        String command = args[0];
        String[] rest = new String[args.length - 1];
        System.arraycopy(args, 1, rest, 0, rest.length);
        CommandLine cmd = new DefaultParser().parse(options, rest);

        if (cmd.hasOption("help") || !cmd.hasOption("stream") || !cmd.hasOption("zookeeper")) {
            printHelp(options);
            System.exit(cmd.hasOption("help") ? 0 : 1);
        }

        String streamId = cmd.getOptionValue("stream");
        int shardId = Integer.parseInt(cmd.getOptionValue("shard", "0"));
        File report = new File(cmd.getOptionValue("report", "corfu_reconfig.csv"));

        try (CorfuAdmin admin = new CorfuAdmin(
                cmd.getOptionValue("zookeeper"), streamId, shardId)) {
            switch (command) {
                case "create": {
                    List<ReplicaSet> sets = new ArrayList<>();
                    sets.add(parseSet(cmd, ReplicaSet.Role.HOME));
                    if (cmd.hasOption("mirror-set")) {
                        sets.add(new ReplicaSet(
                                cmd.getOptionValue("mirror-set"), ReplicaSet.Role.MIRROR, 0,
                                required(cmd, "mirror-sequencer"),
                                parsePeers(required(cmd, "mirror-peers"))));
                    }
                    admin.createStream(sets, Layout.Engine.valueOf(
                            cmd.getOptionValue("engine", "raft").trim().toUpperCase()));
                    System.out.println(admin.current());
                    break;
                }
                case "dup": {
                    ReconfigReport result = admin.dup(parseSet(cmd, ReplicaSet.Role.MIRROR));
                    result.appendTo(report);
                    System.out.println(result);
                    break;
                }
                case "move-mirror": {
                    ReconfigReport result = admin.moveMirror(
                            parseSet(cmd, ReplicaSet.Role.MIRROR));
                    result.appendTo(report);
                    System.out.println(result);
                    break;
                }
                case "move": {
                    ReconfigReport result = admin.move();
                    result.appendTo(report);
                    System.out.println(result);
                    break;
                }
                case "status": {
                    Layout layout = admin.current();
                    System.out.println("epoch:     " + layout.epoch());
                    System.out.println("sequencer: " + layout.sequencerEndpoint());
                    for (ReplicaSet set : layout.sets()) {
                        System.out.printf("  %-8s %-6s from=%d peers=%s%n",
                                set.name(), set.role(), set.startPosition(), set.peers());
                    }
                    System.out.println("chain tail: " + layout.chainTail().name());
                    break;
                }
                default:
                    System.err.println("unknown command: " + command);
                    printHelp(options);
                    System.exit(1);
            }
        }
    }

    private static ReplicaSet parseSet(CommandLine cmd, ReplicaSet.Role role) {
        // start_position is set by the admin at the seal point, not by the caller.
        return new ReplicaSet(required(cmd, "set"), role, 0,
                required(cmd, "sequencer"), parsePeers(required(cmd, "peers")));
    }

    private static List<PeerAddress> parsePeers(String spec) {
        List<PeerAddress> peers = new ArrayList<>();
        for (String one : spec.split(",")) {
            peers.add(PeerAddress.parse(one.trim()));
        }
        return peers;
    }

    private static String required(CommandLine cmd, String option) {
        String value = cmd.getOptionValue(option);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("--" + option + " is required for this command");
        }
        return value;
    }

    private static void printHelp(Options options) {
        new HelpFormatter().printHelp(
                "CorfuCli <create|dup|move|move-mirror|status> [options]", options);
    }
}
