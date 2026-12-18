package org.dassl.skylog.corfu;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Hands out ports for in-process Corfu clusters.
 *
 * <p>Ratis and gRPC bind their own listeners, so a port has to be chosen <i>before</i> the server
 * is constructed. That leaves an unavoidable gap between picking a port and binding it, and the
 * naive "open a socket on port 0, read the port, close it" is racy across that gap.
 *
 * <p>In practice almost all of that raciness was self-inflicted rather than caused by other
 * processes. Surefire runs every test class in one JVM, so a port released by a previous test is
 * a prime candidate for the OS to hand straight back -- while the previous server is still
 * shutting down or the socket is in TIME_WAIT. Two things fix it:
 *
 * <ul>
 *   <li><b>Never reuse a port within the JVM.</b> The static set below is the important part: it
 *       removes collisions between tests, which is where they actually came from.</li>
 *   <li><b>Allocate a batch with every socket open at once</b>, then close them together. The OS
 *       cannot hand the same port to two sockets simultaneously, so a batch is internally
 *       distinct by construction, and the window where the ports are unowned is as short as
 *       possible.</li>
 * </ul>
 *
 * <p>What remains is a genuine race with unrelated processes on the machine, which no
 * pick-then-bind scheme can close. That is rare enough to live with, and it now fails loudly at
 * bind time rather than intermittently mid-test.
 */
final class TestPorts {

    /** Every port this JVM has already handed out, so no two tests can be given the same one. */
    private static final Set<Integer> HANDED_OUT = ConcurrentHashMap.newKeySet();

    private TestPorts() {}

    static int allocate() throws IOException {
        return allocate(1)[0];
    }

    /**
     * @param count how many distinct, currently-free ports are needed
     * @return the ports, all released and ready to be bound by the caller
     */
    static synchronized int[] allocate(int count) throws IOException {
        List<ServerSocket> held = new ArrayList<>(count);
        int[] ports = new int[count];
        try {
            int found = 0;
            int attempts = 0;
            while (found < count) {
                if (++attempts > count * 50) {
                    throw new IOException(
                            "could not find " + count + " unused ports after " + attempts
                                    + " attempts; " + HANDED_OUT.size() + " already handed out");
                }
                ServerSocket socket = new ServerSocket(0);
                socket.setReuseAddress(true);
                int port = socket.getLocalPort();
                // Hold every candidate open, including rejected ones, so the OS cannot offer the
                // same port twice inside this batch.
                held.add(socket);
                if (HANDED_OUT.add(port)) {
                    ports[found++] = port;
                }
            }
        } finally {
            for (ServerSocket socket : held) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // Closing a probe socket cannot fail in a way the caller can act on.
                }
            }
        }
        return ports;
    }
}
