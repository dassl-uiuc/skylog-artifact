package org.dassl.skylog.demo;

import java.util.*;
import java.io.*;
import java.util.concurrent.*;
import org.dassl.skylog.client.ClientAppender;
import org.dassl.skylog.client.ClientFactory;
import org.HdrHistogram.Histogram;
import com.google.common.util.concurrent.RateLimiter;
import org.apache.commons.cli.*;
import sun.misc.Signal;
import sun.misc.SignalHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SkyLogProducer {
    static Logger LOGGER = LoggerFactory.getLogger(SkyLogProducer.class);

    private static final String DEFAULT_MODE = "order";
    private static final int DEFAULT_MAX_RECORDS = 200000;
    private static final String DEFAULT_ZK_SERVER = "localhost:2181";

    private static final ConcurrentMap<Integer, long[]> stats = new ConcurrentHashMap<>();
    private static volatile boolean shutdown = false;
    private static volatile int shutDownThread = -1;
    private static final ConcurrentMap<Integer, Histogram> latencyHistograms = new ConcurrentHashMap<>();

    // Shared statistics for periodic reporting
    private static final ConcurrentMap<Integer, long[]> liveStats = new ConcurrentHashMap<>();
    private static long startTime = 0;

    /**
     * Latency samples before this point are not recorded in the histograms.
     *
     * <p>Zero by default, so nothing changes unless a run asks for it. The first appends of a run
     * pay costs that recur nowhere else -- connection setup per thread, and under the Raft engine
     * leader discovery -- and because a histogram never forgets, one such sample fixes p100 for
     * the whole run. Measured on this cluster: a 120 s run had exactly one second above 150 ms,
     * at t=5 s, and it set p100 = 3079 ms against a p50 of 38 ms.
     *
     * <p>Deliberately applied to the histograms only. The per-second series still records the
     * warm-up, so the cost stays visible in the data rather than being quietly removed.
     */
    private static long warmupEndNanos = Long.MIN_VALUE;

    /** True once the warm-up window has passed, or immediately if none was asked for. */
    private static boolean pastWarmup() {
        return System.nanoTime() >= warmupEndNanos;
    }
    private static volatile long lastReportTime = 0;
    private static volatile long lastTotalOps = 0;
    private static volatile long lastTotalLatencyNs = 0;

    private static String zkConnect;

    public static void writeCsv(String filename, int numclients, long totalRequests, double timeSec, double throughput, double throughputMbps, double avgLatencyMs, double p99LatencyMs, boolean includeTimestamp) {
        File file = new File(filename);
        boolean writeHeader = !file.exists();

        try (FileWriter fw = new FileWriter(file, true);
            BufferedWriter bw = new BufferedWriter(fw);
            PrintWriter out = new PrintWriter(bw)) {

            if (writeHeader) {
                String header = "clients,totalRequests,timeSec,throughput,throughputMbps,avgLatencyMs,p99LatencyMs";
                if (includeTimestamp) {
                    header += ",timestampMode";
                }
                out.println(header);
            }

            String data = String.format("%d,%d,%.4f,%.2f,%.2f,%.3f,%.3f", numclients, totalRequests, timeSec, throughput, throughputMbps, avgLatencyMs, p99LatencyMs);
            if (includeTimestamp) {
                data += ",true";
            }
            out.println(data);

        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public static void writePercentilesCsv(String filename) {
        File file = new File(filename);

        try (FileWriter fw = new FileWriter(file, false); 
            BufferedWriter bw = new BufferedWriter(fw);
            PrintWriter out = new PrintWriter(bw)) {
            String header = "percentile,valueMs";
            out.println(header);

            Histogram combinedHistogram = new Histogram(1, 3600000000L, 3); 
            for (Histogram histogram : latencyHistograms.values()) {
                combinedHistogram.add(histogram);
            }

            if (combinedHistogram.getTotalCount() > 0) {
                for (double percentile = 1.0; percentile <= 100.0; percentile += 1.0) {
                    double latencyMs = combinedHistogram.getValueAtPercentile(percentile) / 1_000_000.0; 
                    out.printf("%.1f,%.3f%n", percentile, latencyMs);
                }
            }

        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public static void main(String[] args) throws Exception {
        Options options = new Options();

        options.addRequiredOption("t", "topic", true, "Topic/stream name");
        options.addRequiredOption("o", "output", true, "Output CSV file path");
        options.addRequiredOption("r", "runtime", true, "Maximum runtime in seconds");
        options.addRequiredOption("n", "threads", true, "Number of producer threads");
        options.addRequiredOption("s", "size", true, "Payload size in bytes");
        options.addOption("m", "mode", true, "Producer mode (default: " + DEFAULT_MODE + ")");
        options.addOption(null, "timestamp", false, "Include timestamp in payload (default: false)");
        options.addOption(null, "max-records", true, "Maximum number of records per thread (default: " + DEFAULT_MAX_RECORDS + ")");
        options.addOption("z", "zookeeper", true, "ZooKeeper server address (default: " + DEFAULT_ZK_SERVER + ")");
        options.addOption(null, "rate", true, "Max total records/sec across all threads (default: unlimited)");
        options.addOption(null, "warmup", true,
                "Seconds to exclude from the latency histograms (default: 0). The first appends of "
                        + "a run pay one-off costs -- connection setup, and under Raft leader "
                        + "discovery -- which land in p100 and stay there. Excluding them reports "
                        + "steady state; the per-second series still shows the warm-up, so the "
                        + "cost remains visible rather than being hidden.");
        options.addOption(null, "inflight", true,
                "Max concurrent appends per thread (default: 1, i.e. wait for each ack). Raising "
                        + "it lets one thread pipeline appends, which is how a system whose ack "
                        + "crosses a WAN reaches the same throughput as one that acks locally.");
        options.addOption("h", "help", false, "Print this help message");

        CommandLineParser parser = new DefaultParser();
        HelpFormatter formatter = new HelpFormatter();
        CommandLine cmd;

        try {
            cmd = parser.parse(options, args);

            if (cmd.hasOption("help")) {
                formatter.printHelp("SkyLogProducer", options);
                return;
            }
        } catch (ParseException e) {
            System.err.println("Error parsing command line: " + e.getMessage());
            formatter.printHelp("SkyLogProducer", options);
            System.exit(1);
            return;
        }

        String topic = cmd.getOptionValue("topic");
        String outputFile = cmd.getOptionValue("output");
        int maxRuntimeSeconds = Integer.parseInt(cmd.getOptionValue("runtime"));
        int numThreads = Integer.parseInt(cmd.getOptionValue("threads"));
        int payloadSizeBytes = Integer.parseInt(cmd.getOptionValue("size"));
        String mode = cmd.getOptionValue("mode", DEFAULT_MODE);
        boolean includeTimestamp = cmd.hasOption("timestamp");
        int maxRecords = cmd.hasOption("max-records")
            ? Integer.parseInt(cmd.getOptionValue("max-records"))
            : DEFAULT_MAX_RECORDS;
        zkConnect = cmd.getOptionValue("zookeeper", DEFAULT_ZK_SERVER);
        double rate = cmd.hasOption("rate") ? Double.parseDouble(cmd.getOptionValue("rate")) : -1;
        final int inflight = cmd.hasOption("inflight")
                ? Integer.parseInt(cmd.getOptionValue("inflight")) : 1;

        Signal.handle(new Signal("USR2"), new SignalHandler() {
            public void handle(Signal sig) {
                System.out.println("\nReceived SIGUSR2, shutting down gracefully...");
                shutdown = true;
            }
        });

        Signal.handle(new Signal("USR1"), new SignalHandler() {
            public void handle(Signal sig) {
                LOGGER.info("Received SIGUSR1, shutting down one producer thread...");
                shutDownThread = 5;
            }
        });

        System.out.printf("Starting producer with %d threads, %d bytes payload, mode: %s, timestamp: %s, rate: %s%n",
                         numThreads, payloadSizeBytes, mode, includeTimestamp,
                         rate > 0 ? String.format("%.1f ops/s", rate) : "unlimited");
        System.out.printf("  in-flight appends per thread: %d%s%n", inflight,
                          inflight <= 1 ? " (synchronous)" : " (pipelined)");

        int warmupSeconds = cmd.hasOption("warmup")
                ? Integer.parseInt(cmd.getOptionValue("warmup")) : 0;
        ProduceSky(maxRuntimeSeconds, numThreads, payloadSizeBytes, topic, outputFile, mode,
                includeTimestamp, maxRecords, rate, inflight, warmupSeconds);
    }

    private static void ProduceSky(int maxRuntimeSeconds, int numThreads, int payloadSizeBytes,
                                 String topic, String outputFile, String mode, boolean includeTimestamp, int maxRecords, double rate,
                                 final int inflight, int warmupSeconds) throws Exception {
        RateLimiter rateLimiter = rate > 0 ? RateLimiter.create(rate) : null;
       
        ExecutorService pool = Executors.newFixedThreadPool(numThreads);
        startTime = System.nanoTime();
        lastReportTime = startTime;
        warmupEndNanos = startTime + TimeUnit.SECONDS.toNanos(warmupSeconds);
        if (warmupSeconds > 0) {
            System.out.printf("  excluding the first %d s from the latency histograms%n",
                    warmupSeconds);
        }
        
        // Per-second throughput series. The aggregate CSV written at the end averages the whole
        // run, which is useless for anything that changes mid-run -- a reconfiguration stall is
        // exactly that. Wall-clock is included so the dip can be lined up against the admin's
        // corfu_reconfig.csv, which records when each reconfiguration started.
        final PrintWriter seriesWriter = new PrintWriter(new BufferedWriter(
                new FileWriter(outputFile.replace(".csv", "_timeseries.csv"))));
        seriesWriter.println("wallClockMillis,time,elapsedSec,totalOps,opsPerSec,mbPerSec,avgLatencyMs");

        // Start periodic reporting thread
        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor();
        reporter.scheduleAtFixedRate(() -> {
            if (shutdown) return;
            
            long currentTime = System.nanoTime();
            double elapsedSec = (currentTime - lastReportTime) / 1e9;
            double totalElapsedSec = (currentTime - startTime) / 1e9;
            lastReportTime = currentTime;

            long totalOps = 0;
            long totalLatencyNs = 0;
            
            for (long[] arr : liveStats.values()) {
                totalOps += arr[0];
                totalLatencyNs += arr[2];
            }
            long deltaOps = totalOps - lastTotalOps;
            long deltaLatencyNs = totalLatencyNs - lastTotalLatencyNs;
            lastTotalOps = totalOps;
            lastTotalLatencyNs = totalLatencyNs;
            
            if (totalOps > 0 && elapsedSec > 0) {
                double throughput = deltaOps / elapsedSec;
                double avgLatencyMs = (deltaLatencyNs / 1e6) / deltaOps;
                double throughputMBps = (deltaOps * payloadSizeBytes) / (elapsedSec * 1048576.0);
                
                String timeStr = java.time.LocalTime.now()
                    .format(java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss.SSS"));
                System.out.printf("%s [%6.1fs] %,d ops ⇒ %.0f ops/s (%.1f MBps), Avg Latency: %.3f ms%n",
                    timeStr, totalElapsedSec, totalOps, throughput, throughputMBps, avgLatencyMs);
                seriesWriter.printf("%d,%s,%.1f,%d,%.1f,%.3f,%.3f%n",
                    System.currentTimeMillis(), timeStr, totalElapsedSec, totalOps,
                    throughput, throughputMBps, avgLatencyMs);
                seriesWriter.flush();   // a run that is killed mid-experiment still keeps its series
            }
        }, 1, 1, TimeUnit.SECONDS);
       
        for (int t = 0; t < numThreads; t++) {
            final int threadId = t;
            pool.submit(() -> {
                try {
                    String machineInfo = System.getProperty("user.name") + "@" + 
                                        java.net.InetAddress.getLocalHost().getHostName();
                    int machineHash = Math.abs(machineInfo.hashCode()) % 10000;
                    ClientAppender appender = ClientFactory.appender(topic, 0, zkConnect, "skylog-" + machineHash + "-" + threadId, mode);
                    
                    byte[] payload = new byte[payloadSizeBytes];
                    java.nio.ByteBuffer buffer = null;

                    Histogram histogram = latencyHistograms.computeIfAbsent(threadId, k -> new Histogram(1, 3600000000L, 3)); 
                    
                    if (includeTimestamp) {
                        buffer = java.nio.ByteBuffer.wrap(payload);
                        java.util.Arrays.fill(payload, 8, payloadSizeBytes, (byte) 'a');
                    } else {
                        new Random().nextBytes(payload);
                    }
                  
                    long count = 0;
                    long totalLatencyNs = 0;
                    long start = System.nanoTime();
                    long deadline = start + TimeUnit.SECONDS.toNanos(maxRuntimeSeconds);

                    if (inflight <= 1) {
                    while (System.nanoTime() < deadline && !shutdown && count < maxRecords) {
                        if (shutDownThread == threadId) break;
                        if (rateLimiter != null) rateLimiter.acquire();
                        if (includeTimestamp) {
                            // Embed timestamp in first 8 bytes
                            long tSend = System.currentTimeMillis();
                            buffer.rewind();
                            buffer.putLong(tSend);
                        }
                        long sendStart = System.nanoTime();

                        try {
                            long offset = appender.send(payload).get();
                            if (offset < 0) {
                                continue;  // skip failed send
                            }
                        } catch (RuntimeException | java.util.concurrent.ExecutionException e) {
                            // A failed append (e.g. the home cloud is down and Kafka expires the
                            // record) must not end the thread: it keeps appending so it resumes as
                            // soon as the controller installs a new configuration (Fig 12).
                            System.out.printf("Thread %d send exception: %s%n", threadId, e.getMessage());
                            continue;
                        }
                        
                        long sendEnd = System.nanoTime();
                        long latencyNs = sendEnd - sendStart;
                        if (pastWarmup()) {
                            histogram.recordValue(latencyNs);
                        }
                        totalLatencyNs += latencyNs;
                        count++;
                        long duration = System.nanoTime() - start;
                        liveStats.put(threadId, new long[]{count, duration, totalLatencyNs});
                    }
                    } else {
                        // Pipelined: keep up to `inflight` appends outstanding on this thread's
                        // own client, instead of waiting for each ack. Throughput per thread stops
                        // being 1/latency, which is what lets a system whose ack crosses a WAN
                        // offer the same load as one that acks locally.
                        //
                        // Latency is still measured per append, from just before its send to its
                        // own completion, so the reported figure means the same thing either way.
                        final java.util.concurrent.Semaphore window =
                                new java.util.concurrent.Semaphore(inflight);
                        final java.util.concurrent.atomic.AtomicLong done =
                                new java.util.concurrent.atomic.AtomicLong();
                        final java.util.concurrent.atomic.AtomicLong latSum =
                                new java.util.concurrent.atomic.AtomicLong();

                        while (System.nanoTime() < deadline && !shutdown
                                && done.get() < maxRecords) {
                            if (shutDownThread == threadId) break;
                            if (rateLimiter != null) rateLimiter.acquire();
                            window.acquire();

                            // A fresh buffer per send: the shared one cannot be reused here,
                            // because stamping the next timestamp would overwrite the payload of
                            // an append still in flight and corrupt its end-to-end sample.
                            byte[] slot = java.util.Arrays.copyOf(payload, payloadSizeBytes);
                            if (includeTimestamp) {
                                java.nio.ByteBuffer.wrap(slot).putLong(System.currentTimeMillis());
                            }
                            final long sendStart = System.nanoTime();
                            try {
                                appender.send(slot).whenComplete((offset, error) -> {
                                    try {
                                        if (error == null && offset != null && offset >= 0) {
                                            long ns = System.nanoTime() - sendStart;
                                            // HdrHistogram is not thread-safe and completions
                                            // land on transport threads.
                                            if (pastWarmup()) {
                                                synchronized (histogram) {
                                                    histogram.recordValue(ns);
                                                }
                                            }
                                            long n = done.incrementAndGet();
                                            long tot = latSum.addAndGet(ns);
                                            liveStats.put(threadId,
                                                    new long[]{n, System.nanoTime() - start, tot});
                                        }
                                    } finally {
                                        window.release();
                                    }
                                });
                            } catch (RuntimeException e) {
                                window.release();
                                System.out.printf("Thread %d send exception: %s%n",
                                        threadId, e.getMessage());
                            }
                        }
                        // Drain: wait for every outstanding append before reporting.
                        window.acquire(inflight);
                        count = done.get();
                        totalLatencyNs = latSum.get();
                    }

                    long duration = System.nanoTime() - start;
                    stats.put(threadId, new long[]{count, duration, totalLatencyNs});
                    liveStats.put(threadId, new long[]{count, duration, totalLatencyNs});
                    appender.close(shutDownThread != threadId);  // abnormal close if shut down by signal
                } catch (Exception e) {
                    System.out.printf("Thread %d exception: %s%n", threadId, e.getMessage());
                    e.printStackTrace();
                }
            });
        }

        pool.shutdown();
        pool.awaitTermination(maxRuntimeSeconds+20, TimeUnit.SECONDS);
        
        reporter.shutdown();
        reporter.awaitTermination(2, TimeUnit.SECONDS);
        seriesWriter.close();

        long totalOps = 0;
        double totalTimeSec = 0.0;
        double p99LatencyMs = 0.0;
        double avgLatencyMs = 0.0;

        for (long[] arr : stats.values()) {
            totalOps += arr[0];
            totalTimeSec = Math.max(totalTimeSec, arr[1] / 1e9);
        }

        Histogram combinedHistogram = new Histogram(1, 3600000000L, 3);
        for (Histogram histogram : latencyHistograms.values()) {
            combinedHistogram.add(histogram);
        }
        if (combinedHistogram.getTotalCount() > 0) {
            avgLatencyMs = combinedHistogram.getMean() / 1_000_000.0; 
            p99LatencyMs = combinedHistogram.getValueAtPercentile(99.0) / 1_000_000.0; 
        }

        double totalThroughput = totalOps / totalTimeSec;
        double totalBytesSent = totalOps * payloadSizeBytes;
        double throughputMBps = (totalBytesSent) / (totalTimeSec * 1048576.0);
        
        System.out.printf("\n=== FINAL RESULTS ===%n");
        System.out.printf("Completed %,d ops in %.2f s ⇒ %.2f ops/s (%.2f MBps), Avg Latency: %.3f ms, P99 Latency: %.3f ms%n",
            totalOps, totalTimeSec, totalThroughput, throughputMBps, avgLatencyMs, p99LatencyMs);

        writeCsv(outputFile, numThreads, totalOps, totalTimeSec, totalThroughput, throughputMBps, avgLatencyMs, p99LatencyMs, includeTimestamp);
        
        String percentilesFile = outputFile.replace(".csv", "_percentiles.csv");
        writePercentilesCsv(percentilesFile);
    }
}
