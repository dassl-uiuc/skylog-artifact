package org.dassl.skylog.corfu.sequencer;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.dassl.skylog.corfu.CorfuConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Hosts a {@link SequencerService} on a gRPC port.
 *
 * <p>Run one of these in every cloud. Only the one named by the current layout issues positions;
 * the others reject with ERR_WRONG_EPOCH until an {@code Activate} promotes them, which is what
 * makes a {@code move} measure the reconfiguration protocol instead of JVM startup.
 */
public class SequencerServer implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(SequencerServer.class);

    private final SequencerService service;
    private final Server grpcServer;

    public SequencerServer(int port, long epoch, long initialTail) {
        this.service = new SequencerService(epoch, initialTail);
        this.grpcServer = ServerBuilder.forPort(port)
                .addService(service)
                .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                .build();
    }

    public SequencerServer start() throws Exception {
        grpcServer.start();
        LOGGER.info("sequencer up on port {} at epoch {} tail {}",
                grpcServer.getPort(), service.epoch(), service.tail());
        return this;
    }

    public int port() {
        return grpcServer.getPort();
    }

    public SequencerService service() {
        return service;
    }

    @Override
    public void close() {
        grpcServer.shutdownNow();
    }

    public static void main(String[] args) throws Exception {
        Options options = new Options();
        options.addOption("p", "port", true, "Listen port (default: 9600)");
        options.addOption("e", "epoch", true, "Initial layout epoch (default: 0)");
        options.addOption("t", "tail", true, "Initial next position (default: 0)");
        options.addOption("h", "help", false, "Print this help message");

        CommandLine cmd = new DefaultParser().parse(options, args);
        if (cmd.hasOption("help")) {
            new HelpFormatter().printHelp("SequencerServer", options);
            return;
        }

        SequencerServer server = new SequencerServer(
                Integer.parseInt(cmd.getOptionValue("port", "9600")),
                Long.parseLong(cmd.getOptionValue("epoch", "0")),
                Long.parseLong(cmd.getOptionValue("tail", "0")));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        server.start();
        Thread.currentThread().join();
    }
}
