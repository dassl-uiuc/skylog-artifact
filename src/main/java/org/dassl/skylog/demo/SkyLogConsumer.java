package org.dassl.skylog.demo;

import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.client.ClientFactory;
import org.dassl.skylog.client.ClientReader;
import org.apache.commons.cli.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import sun.misc.Signal;
import sun.misc.SignalHandler;

public class SkyLogConsumer {
    private static final String DEFAULT_MODE = "order";
    private static final String DEFAULT_ECHO_SERVER = "localhost";
    private static final int DEFAULT_ECHO_PORT1 = 9090;
    private static final int DEFAULT_ECHO_PORT2 = 9091;
    private static final String DEFAULT_ZK_SERVER = "localhost:2181";
    private static final int DEFAULT_RECORDS_TO_READ = 200000;
    private static final int DEFAULT_SAMPLE_EVERY = 200;
    private static volatile boolean shutdown = false;
    
    // AvgReadLatencyMs (mean wall time of a non-empty reader.read() call over the interval) is the
    // last column so positional parsers of the original five/six columns keep working.
    public static void writePerformanceCsv(String filename, double timeSec, long totalMessages, double totalMB, double msgRate, double throughputMBps, boolean includeLatency, boolean isFirstWrite, double avgReadLatencyMs) {
        try (FileWriter fw = new FileWriter(filename, !isFirstWrite); // false = overwrite, true = append
             BufferedWriter bw = new BufferedWriter(fw);
             PrintWriter out = new PrintWriter(bw)) {

            if (isFirstWrite) {
                String header = "Time(s),TotalMessages,TotalMB,MsgsPerSec,MBPerSec";
                if (includeLatency) {
                    header += ",LatencyMode";
                }
                header += ",AvgReadLatencyMs";
                out.println(header);
            }

            String data = String.format("%.2f,%d,%.2f,%.2f,%.2f", timeSec, totalMessages, totalMB, msgRate, throughputMBps);
            if (includeLatency) {
                data += ",true";
            }
            data += String.format(",%.3f", avgReadLatencyMs);
            out.println(data);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public static void main(String[] args) throws Exception {
        Options options = new Options();

        options.addRequiredOption("s", "stream", true, "Stream ID");
        options.addRequiredOption("p", "shard", true, "Shard ID");
        options.addRequiredOption("c", "cloud", true, "Cloud name");
        options.addRequiredOption("o", "output", true, "Output CSV file path");
        options.addRequiredOption("r", "runtime", true, "Runtime in seconds");
        options.addRequiredOption("i", "interval", true, "Report interval in seconds");
        options.addOption(null, "offset", true, "Starting offset (default: 0)");
        options.addOption("m", "mode", true, "Consumer mode (default: " + DEFAULT_MODE + ")");
        options.addOption(null, "latency", false, "Include end-to-end latency measurement (default: false)");
        options.addOption("e", "echo-server", true, "Echo server address (default: " + DEFAULT_ECHO_SERVER + ")");
        options.addOption(null, "echo-port1", true, "Echo server port 1 (default: " + DEFAULT_ECHO_PORT1 + ")");
        options.addOption(null, "echo-port2", true, "Echo server port 2 (default: " + DEFAULT_ECHO_PORT2 + ")");
        options.addOption("z", "zookeeper", true, "ZooKeeper server address (default: " + DEFAULT_ZK_SERVER + ")");
        options.addOption(null, "max-records", true, "Maximum number of records to read (default: " + DEFAULT_RECORDS_TO_READ + ")");
        options.addOption(null, "read-from-cloud", true, "Cloud whose stream the reader attaches to (default: same as --cloud). "
            + "--cloud still names the output/e2e series; e.g. Fig 8 data mode reads cloud2's copy while reporting as cloud3");
        options.addOption(null, "sample-every", true, "Send an e2e latency echo every N records (default: " + DEFAULT_SAMPLE_EVERY + ")");
        options.addOption("h", "help", false, "Print this help message");

        CommandLineParser parser = new DefaultParser();
        HelpFormatter formatter = new HelpFormatter();
        CommandLine cmd;

        try {
            cmd = parser.parse(options, args);

            if (cmd.hasOption("help")) {
                formatter.printHelp("SkyLogConsumer", options);
                return;
            }
        } catch (ParseException e) {
            System.err.println("Error parsing command line: " + e.getMessage());
            formatter.printHelp("SkyLogConsumer", options);
            System.exit(1);
            return;
        }

        String streamId = cmd.getOptionValue("stream");
        int shardId = Integer.parseInt(cmd.getOptionValue("shard"));
        String cloud = cmd.getOptionValue("cloud");
        String outputCsv = cmd.getOptionValue("output");
        long runtimeSec = Long.parseLong(cmd.getOptionValue("runtime"));
        int reportIntervalSec = Integer.parseInt(cmd.getOptionValue("interval"));
        long startOffset = Long.parseLong(cmd.getOptionValue("offset", "0"));
        String mode = cmd.getOptionValue("mode", DEFAULT_MODE);
        boolean includeLatency = cmd.hasOption("latency");
        String echoServer = cmd.getOptionValue("echo-server", DEFAULT_ECHO_SERVER);
        int echoPort1 = cmd.hasOption("echo-port1")
            ? Integer.parseInt(cmd.getOptionValue("echo-port1"))
            : DEFAULT_ECHO_PORT1;
        int echoPort2 = cmd.hasOption("echo-port2")
            ? Integer.parseInt(cmd.getOptionValue("echo-port2"))
            : DEFAULT_ECHO_PORT2;
        String zkServer = cmd.getOptionValue("zookeeper", DEFAULT_ZK_SERVER);
        int recordsToRead = cmd.hasOption("max-records")
            ? Integer.parseInt(cmd.getOptionValue("max-records"))
            : DEFAULT_RECORDS_TO_READ;

        String readFromCloud = cmd.getOptionValue("read-from-cloud", cloud);
        int sampleEveryN = cmd.hasOption("sample-every")
            ? Integer.parseInt(cmd.getOptionValue("sample-every"))
            : DEFAULT_SAMPLE_EVERY;
        if (sampleEveryN <= 0) {
            throw new IllegalArgumentException("--sample-every must be positive");
        }

        Signal.handle(new Signal("USR2"), new SignalHandler() {
            public void handle(Signal sig) {
                System.out.println("\nReceived SIGUSR2, shutting down gracefully...");
                shutdown = true;
            }
        });

        long runtimeMs = runtimeSec * 1000;
        long errorRecords = 0;
        long emptyRecords = 0;
        long start = System.currentTimeMillis();
        long firstReadTime = 0;
        boolean timerStarted = false;
        long lastReportTime = start;
        long totalMessages = 0;
        long totalBytes = 0;
        long lastReportMessages = 0;
        long lastReportBytes = 0;
        boolean isFirstReport = true;
        long currentOffset = 0;
        // Ordering is a guarantee the log makes, so the benchmark should check it rather than
        // assume it. currentOffset was already tracked here and never read; comparing it against
        // the next record's offset costs one comparison per record and turns "the reader delivers
        // in sequence order" from an assumption into something every run reports on.
        long previousOffset = -1;
        long firstOffsetSeen = -1;
        long outOfOrderRecords = 0;
        long offsetGaps = 0;
        long readCount = 0;
        long intervalReadTimeNs = 0;
        long intervalReadBatches = 0;
        long totalReadTimeNs = 0;
        long totalReadBatches = 0;

        if (!readFromCloud.equals(cloud)) {
            System.out.printf("Reporting as %s, reading from %s%n", cloud, readFromCloud);
        }
        ClientReader reader = ClientFactory.reader(streamId, shardId, zkServer, readFromCloud, startOffset, mode, null);
        E2ELatencyClient e2eclient = null;

        if (includeLatency) {
            e2eclient = new E2ELatencyClient(echoServer, echoPort1, echoPort2);
        }

        System.out.printf("Starting consumer with mode: %s, latency: %s%n", mode, includeLatency);

        PrintWriter readLatencyWriter = new PrintWriter(new BufferedWriter(new FileWriter(cloud + "_read_latency.csv")));
        readLatencyWriter.println("timestamp,readTime");

        while (!shutdown && (firstReadTime == 0 ||
                (System.currentTimeMillis() - firstReadTime <= runtimeMs && totalMessages < recordsToRead))) {
            long readStartTime = System.currentTimeMillis();
            long readStartTimeNs = System.nanoTime();
            Iterable<SkyLogConsumerRecord> batch = reader.read(1000, 0);
            readCount++;
            long readEndTimeNs = System.nanoTime();
            long tRead = System.currentTimeMillis();
            long readTime = readEndTimeNs - readStartTimeNs;

            readLatencyWriter.println(tRead + "," + readTime / 1000.0);

            int batchSize = 0;

            for (SkyLogConsumerRecord record : batch) {
                byte[] payloadBytes = record.getPayloads();
                if (payloadBytes == null){
                    emptyRecords++;
                    continue;  
                }
                if (!timerStarted) {
                    firstReadTime = System.currentTimeMillis();
                    lastReportTime = firstReadTime;
                    timerStarted = true;
                }
                totalBytes += payloadBytes.length;
                totalMessages++;
                
                if (includeLatency) {
                    try {
                        long tSend = java.nio.ByteBuffer.wrap(payloadBytes).getLong();                        
                        if ((totalMessages % sampleEveryN) == 0) {
                            long t3 = System.currentTimeMillis(); 
                            // t3 is stamped per record and t2 (tRead) per batch, deliberately:
                            // the reported e2e is t4-t1, so it is already per-record through the
                            // producer stamp in the payload, and tRead stays the diagnostic for
                            // when the batch itself landed. That distinction only becomes visible
                            // once a fetch waits to fill, which corfu.read.min.entries enables.
                            try {
                                e2eclient.sendEcho(cloud, tSend, tRead, t3);
                            } catch (Exception e) {
                                System.err.println("Failed to send echo for offset: " + record.getOffset());
                                e.printStackTrace();
                            }
                        }
                    } catch (Exception e) {
                        System.err.println("Failed to parse payload");
                        if (errorRecords == 1){
                            System.err.println("Payload: " + new String(payloadBytes, StandardCharsets.UTF_8));
                            System.err.println("Offset: " + record.getOffset());
                        }
                        errorRecords++;
                    }
                }
                batchSize++;
                currentOffset = record.getOffset();
                if (firstOffsetSeen < 0) {
                    firstOffsetSeen = currentOffset;
                }
                if (previousOffset >= 0) {
                    if (currentOffset <= previousOffset) {
                        // Delivered out of order, or delivered twice. Either breaks the log's
                        // contract, so it is counted rather than silently tolerated.
                        outOfOrderRecords++;
                        if (outOfOrderRecords <= 5) {
                            System.err.printf("OUT OF ORDER: offset %d followed %d%n",
                                    currentOffset, previousOffset);
                        }
                    } else if (currentOffset != previousOffset + 1) {
                        // A hole. Legal -- a filled position surfaces as junk and is skipped
                        // above -- but worth reporting, since a gap that is not a hole is loss.
                        offsetGaps++;
                    }
                }
                previousOffset = currentOffset;
            }

            if (batchSize > 0) {
                intervalReadTimeNs += readTime;
                intervalReadBatches++;
                totalReadTimeNs += readTime;
                totalReadBatches++;
            }

            long now = System.currentTimeMillis();
            if (timerStarted && now - lastReportTime >= reportIntervalSec*1000L) {
                double timeSinceStart = (now - firstReadTime) / 1000.0;
                double intervalSec = (now - lastReportTime) / 1000.0;
                long intervalMessages = totalMessages - lastReportMessages;
                long intervalBytes = totalBytes - lastReportBytes;
                double intervalMB = intervalBytes / (1024.0 * 1024.0);
                double msgRate = intervalSec > 0 ? intervalMessages / intervalSec : 0.0;
                double mbRate = intervalSec > 0 ? intervalMB / intervalSec : 0.0;
                double totalMBSoFar = totalBytes / (1024.0 * 1024.0);

                String timeStr = java.time.LocalTime.now()
                    .format(java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss.SSS"));
                System.out.printf("%s [%.2fs] Read %,d msgs (%.2f MB total), %.2f msgs/s, %.2f MB/s%n",
                        timeStr, timeSinceStart, totalMessages, totalMBSoFar, msgRate, mbRate);

                double avgReadLatencyMs = intervalReadBatches > 0 ? intervalReadTimeNs / 1e6 / intervalReadBatches : 0.0;
                writePerformanceCsv(outputCsv, timeSinceStart, totalMessages, totalMBSoFar, msgRate, mbRate, includeLatency, isFirstReport, avgReadLatencyMs);
                intervalReadTimeNs = 0;
                intervalReadBatches = 0;
                isFirstReport = false;
                lastReportTime = now;
                lastReportMessages = totalMessages;
                lastReportBytes = totalBytes;
            }
        }

        double totalSec = firstReadTime > 0 ? (System.currentTimeMillis() - firstReadTime) / 1000.0 : 0.0;
        double mbRead = totalBytes / (1024.0 * 1024.0);
        double msgRate = totalSec > 0 ? totalMessages / totalSec : 0.0;
        double mbRate = totalSec > 0 ? mbRead / totalSec : 0.0;

        System.out.printf("\n[FINAL]%n");
        System.out.printf("Duration: %.2fs, Total Messages: %,d, Total MB: %.2f, Avg Throughput: %.2f MB/s, Msgs/sec: %.2f%n",
                totalSec, totalMessages, mbRead, mbRate, msgRate);
        System.out.printf("Empty records: %d, Error records: %d%n", emptyRecords, errorRecords);
        System.out.printf("Out-of-order records: %d, offset gaps: %d, first=%d last=%d%n",
                outOfOrderRecords, offsetGaps,
                totalMessages > 0 ? firstOffsetSeen : -1, currentOffset);

        double overallAvgReadLatencyMs = totalReadBatches > 0 ? totalReadTimeNs / 1e6 / totalReadBatches : 0.0;
        writePerformanceCsv(outputCsv, totalSec, totalMessages, mbRead, msgRate, mbRate, includeLatency, isFirstReport, overallAvgReadLatencyMs);
        writeCheckpointToFile("checkpoint.txt", currentOffset);

        try {
            if (e2eclient != null) {
                e2eclient.close();
            }
        } catch (IOException e) {
            System.err.println("Failed to close E2E latency client: " + e.getMessage());
        } finally {
            reader.close();
        }
        reader.printStat();
    }

    private static void writeCheckpointToFile(String checkpointName, long checkpoint) {
        try {
            FileWriter checkpointFileWriter = new FileWriter(checkpointName);
            checkpointFileWriter.write(String.valueOf(checkpoint));
            checkpointFileWriter.close();
            System.out.println("Saved last checkpoint " + checkpoint + " to " + checkpointName);
        } catch (IOException e) {
            System.err.println("Failed to write checkpoint file: " + e.getMessage());
        }
    }
}
