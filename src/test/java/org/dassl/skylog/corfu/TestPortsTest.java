package org.dassl.skylog.corfu;

import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guards the property that actually caused flaky cluster tests: a port handed to one test being
 * handed to another while the first server is still shutting down.
 */
class TestPortsTest {

    @Test
    void aBatchIsInternallyDistinct() throws Exception {
        int[] ports = TestPorts.allocate(16);
        Set<Integer> distinct = new HashSet<>();
        for (int port : ports) {
            assertTrue(distinct.add(port), "port " + port + " appeared twice in one batch");
            assertTrue(port > 0 && port < 65536, "implausible port " + port);
        }
        assertEquals(16, distinct.size());
    }

    @Test
    void separateAllocationsNeverOverlap() throws Exception {
        Set<Integer> seen = new HashSet<>();
        for (int round = 0; round < 20; round++) {
            for (int port : TestPorts.allocate(8)) {
                assertTrue(seen.add(port),
                        "port " + port + " was handed out twice across allocations, which is how "
                                + "one test ends up binding a port another test is still using");
            }
        }
    }

    @Test
    void allocatedPortsAreActuallyBindable() throws Exception {
        for (int port : TestPorts.allocate(8)) {
            try (ServerSocket socket = new ServerSocket(port)) {
                assertEquals(port, socket.getLocalPort());
            }
        }
    }
}
