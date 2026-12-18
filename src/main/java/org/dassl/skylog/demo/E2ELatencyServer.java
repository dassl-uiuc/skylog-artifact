package org.dassl.skylog.demo;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ConcurrentHashMap;
import org.HdrHistogram.Histogram;

public class E2ELatencyServer {
    private final int port;
    private final int udpPort;
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final ConcurrentHashMap<String, FileWriter> csvWriters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Histogram> histograms = new ConcurrentHashMap<>();
    private final AtomicBoolean isHistogramWritten = new AtomicBoolean(false);
    private volatile boolean running = true;

    public E2ELatencyServer(int port, int udpPort) throws IOException { 
        this.port = port; 
        this.udpPort = udpPort;
    }

    private FileWriter getCsvWriter(String cloud) throws IOException {
        return csvWriters.computeIfAbsent(cloud, k -> {
            try {
                FileWriter writer = new FileWriter("./latency_results_" + cloud + ".csv", true);
                writer.write("cloud,sendTime,receiveTime,T3,T4,totalTime,e2eLatencyMs\n");
                writer.flush();
                return writer;
            } catch (IOException e) {
                System.err.println("Failed to create CSV writer for " + cloud + ": " + e.getMessage());
                return null;
            }
        });
    }

    /**
     * Seconds of a cloud's samples to leave out of its histogram, from the first record seen.
     *
     * <p>The counterpart of the producer's {@code --warmup}: the two must agree, or the append and
     * end-to-end percentile files describe different populations of the same run. Set from the
     * environment rather than a flag because the echo server is started by a different script than
     * the producer and the two would otherwise drift apart.
     *
     * <p>The CSV of raw samples is written regardless, so nothing is lost -- only the histogram
     * that feeds e2elatency_distribution_*.csv skips the window.
     */
    private static final long WARMUP_MS =
            Long.parseLong(System.getenv().getOrDefault("CORFU_E2E_WARMUP_MS", "0"));

    /** First t1 seen per cloud; the warm-up window is measured from it. */
    private final ConcurrentHashMap<String, Long> firstSeen = new ConcurrentHashMap<>();

    /**
     * Whether this sample is past its cloud's warm-up.
     *
     * <p>Keyed per cloud because the two consumers start independently, and measured from the
     * first record rather than from process start: the echo server is up well before the producer
     * is, so its own clock would exclude nothing.
     */
    private boolean pastWarmup(String cloud, long t1) {
        if (WARMUP_MS <= 0) {
            return true;
        }
        long first = firstSeen.computeIfAbsent(cloud, k -> t1);
        return t1 - first >= WARMUP_MS;
    }

    private Histogram getHistogram(String cloud) {
        return histograms.computeIfAbsent(cloud, k -> new Histogram(300000, 3));
    }

    public void start() {
        // Start UDP listener
        new Thread(this::udpLoop, "udp-echo").start();
        
        try (ServerSocket ss = new ServerSocket()) {
            ss.setReuseAddress(true);
            ss.bind(new InetSocketAddress("0.0.0.0", port), 128);
            System.out.println("Latency Server listening on 0.0.0.0:" + port);

            while (running) {
                try {
                    final Socket s = ss.accept();
                    System.out.println("Connection from " + s.getRemoteSocketAddress());
                    pool.submit(() -> handleClient(s));
                } catch (IOException e) {
                    if (running) {
                        System.err.println("Error accepting connection: " + e.getMessage());
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("Server socket error: " + e.getMessage());
        } finally {
            shutdown();
        }
    }

    private void udpLoop() {
        byte[] buf = new byte[512]; 
        try (DatagramSocket ds = new DatagramSocket(udpPort)) {
            ds.setReuseAddress(true);
            System.out.println("UDP listening on 0.0.0.0:" + udpPort);

            while (running) {
                try {
                    DatagramPacket pkt = new DatagramPacket(buf, buf.length);
                    ds.receive(pkt);
                    long t4 = System.currentTimeMillis();                
                    
                    try (DataInputStream in = new DataInputStream(
                            new ByteArrayInputStream(pkt.getData(), 0, pkt.getLength()))) {

                        String cloud = in.readUTF();
                        long t1 = in.readLong();
                        long t2 = in.readLong();
                        long t3 = in.readLong();
                        long oneWay = in.readLong();

                        long total = t4 - t1;
                        long e2e = total - oneWay;

                        System.out.printf("[UDP %s] t1=%d t2=%d t3=%d t4=%d total=%dms e2e≈%dms%n",
                                cloud, t1, t2, t3, t4, total, e2e);

                        // Write to cloud-specific CSV file
                        FileWriter csvWriter = getCsvWriter(cloud);
                        if (csvWriter != null) {
                            synchronized (csvWriter) {
                                csvWriter.write(cloud + "," + t1 + "," + t2 + "," + t3 + "," + t4 + "," + total + "," + e2e + "\n");
                                csvWriter.flush();
                            }
                        }
                        
                        // Record in cloud-specific histogram, unless still in the warm-up window.
                        // The raw CSV above is written either way. A negative value (the reader's
                        // one-way estimate exceeded this round trip) is not a latency: skip it.
                        if (e2e < 0) {
                            System.err.printf("[UDP %s] skipping negative e2e %d ms%n", cloud, e2e);
                        } else if (pastWarmup(cloud, t1)) {
                            getHistogram(cloud).recordValue(e2e);
                        }

                    } catch (IOException | RuntimeException parseErr) {
                        // One bad packet must not end the loop: later samples would be lost.
                        System.err.println("UDP sample error: " + parseErr);
                    }
                } catch (IOException e) {
                    if (running) {
                        System.err.println("UDP receive error: " + e.getMessage());
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("UDP socket error: " + e.getMessage());
        }
    }

    private void handleClient(Socket s) {
        try (s;
             DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream out = new DataOutputStream(s.getOutputStream())) {
            s.setSoTimeout(30000); 
            
            while (running) {
                try {
                    String message = in.readUTF();
                    if ("PING".equals(message)) {
                        out.writeUTF("PONG");
                        out.flush();
                        System.out.println("Responded to PING from " + s.getRemoteSocketAddress());
                    }
                } catch (SocketTimeoutException e) {
                    continue;
                }
            }
        } catch (EOFException eof) {
            System.out.println("Client " + s.getRemoteSocketAddress() + " closed connection.");
            writeHistogramsIfNeeded();
        } catch (IOException io) {
            System.out.println("Client " + s.getRemoteSocketAddress() + " I/O error: " + io.getMessage());
        }
    }

    private void writeHistogramsIfNeeded() {
        if (isHistogramWritten.compareAndSet(false, true)) {
            writeHistogramsToFiles();
        }
    }

    private void writeHistogramsToFiles() {
        for (String cloud : histograms.keySet()) {
            try {
                String fileName = "e2elatency_distribution_" + cloud + ".csv";
                Histogram histogram = histograms.get(cloud);
                
                try (PrintStream printStream = new PrintStream(new FileOutputStream(fileName))) {
                    printStream.println("Percentile,LatencyMs");
                    for (int p = 1; p <= 99; p++) {
                        double percentile = histogram.getValueAtPercentile(p);
                        printStream.printf("%d, %.2f\n", p, percentile);
                    }
                }
                System.out.println("Histogram for " + cloud + " written to " + fileName);
                System.out.println("Average e2e latency for " + cloud + ": " + histogram.getMean() + " ms");
            } catch (IOException e) {
                System.err.println("Failed to write histogram for " + cloud + ": " + e.getMessage());
            }
        }
    }
    
    public void shutdown() {
        running = false;
        pool.shutdownNow();
        
        // Close all CSV writers
        for (FileWriter writer : csvWriters.values()) {
            try {
                if (writer != null) {
                    writer.close();
                }
            } catch (IOException e) {
                System.err.println("Error closing CSV writer: " + e.getMessage());
            }
        }
        
        // Write histograms on shutdown
        writeHistogramsIfNeeded();
    }

    public static void main(String[] args) {
        int port = (args.length > 0) ? Integer.parseInt(args[0]) : 9090;
        int udpPort = (args.length > 1) ? Integer.parseInt(args[1]) : 9091;
        
        // Create a final reference for the shutdown hook
        final E2ELatencyServer[] serverRef = {null};
        
        try {
            System.out.println("Latency Server starting on port " + port);
            serverRef[0] = new E2ELatencyServer(port, udpPort);
            
            // Add shutdown hook for graceful shutdown
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("Shutting down server...");
                if (serverRef[0] != null) {
                    serverRef[0].shutdown();
                }
            }));
            
            serverRef[0].start();
        } catch (IOException e) {
            System.err.println("Failed to start server: " + e.getMessage());
            System.exit(1);
        }
    }
}
