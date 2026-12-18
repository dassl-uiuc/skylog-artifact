package org.dassl.skylog.demo;

import java.io.*;
import java.net.*;

public class E2ELatencyClient {
    private final Socket socket;
    private final DataOutputStream out;
    private final DataInputStream in;
    private volatile long oneWayDelayMs = 0;
    private final DatagramSocket udp;  
    private final InetSocketAddress udpDst;
    private volatile boolean running = true;

    public E2ELatencyClient(String host, int port, int udpPort) throws IOException {
        this.socket = new Socket(host, port);
        this.socket.setKeepAlive(true);
        this.out = new DataOutputStream(socket.getOutputStream());
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));

        this.udp = new DatagramSocket();  
        this.udp.setTrafficClass(0x10);
        this.udpDst = new InetSocketAddress(InetAddress.getByName(host), udpPort);

        Thread probeThread = new Thread(() -> getRTT(), "RTT-Probe");
        probeThread.setDaemon(true);
        probeThread.start();
    }

    private void getRTT() {
        while (running) {
            try {
                long start = System.currentTimeMillis();
                out.writeUTF("PING");
                out.flush();
                in.readUTF(); // Wait for PONG
                long end = System.currentTimeMillis();
                
                long rtt = end - start;
                System.out.println("RTT is " + rtt + "ms");
                oneWayDelayMs = rtt / 2;
            } catch (IOException e) {
                System.err.println("RTT probing failed: " + e.getMessage());
                break;
            }
            
            try { 
                Thread.sleep(5000); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public void sendEcho(String cloud, long t1, long t2, long t3) throws IOException {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream(64);
             DataOutputStream dos = new DataOutputStream(bos)) {
            
            dos.writeUTF(cloud);           
            dos.writeLong(t1);
            dos.writeLong(t2);
            dos.writeLong(t3);
            dos.writeLong(oneWayDelayMs);  
            dos.flush();

            byte[] payload = bos.toByteArray();
            DatagramPacket pkt = new DatagramPacket(payload, payload.length, udpDst);
            udp.send(pkt);
        }
    }
    
    public void close() throws IOException {
        running = false;
        if (socket != null && !socket.isClosed()) {
            socket.close();
        }
        if (udp != null && !udp.isClosed()) {
            udp.close();
        }
    }
}
