package org.dassl.skylog.corfu;

import org.dassl.skylog.corfu.proto.Status;

/**
 * Carries a {@link Status} through a Ratis rejection.
 *
 * <p>When the state machine refuses a write in {@code startTransaction}, Ratis surfaces that to
 * the client as a {@code StateMachineException} -- and it <b>throws</b> it, completing the future
 * exceptionally rather than returning a failed reply, so the reply-inspecting path never sees it.
 * There is no structured channel for a status on that route, so the status is encoded in the
 * exception message and parsed back out here.
 *
 * <p>Confined to this one class deliberately: the alternative is the same string literal spread
 * across the server and the client, where a typo would silently turn "sealed" into "unknown error"
 * and convert a clean reconfiguration stall into a dropped record.
 */
public final class RejectMarker {

    private static final String PREFIX = "CORFU_REJECT:";

    private RejectMarker() {}

    /** Builds the message a rejecting {@code StateMachineException} should carry. */
    public static String encode(Status status, String detail) {
        return PREFIX + status.name() + ":" + detail;
    }

    /**
     * Recovers the status from a throwable chain.
     *
     * @return the encoded status, or null if this throwable is not one of our rejections (i.e. it
     *         is a genuine transport or server failure and should be retried)
     */
    public static Status statusFrom(Throwable throwable) {
        for (Throwable t = throwable; t != null && t.getCause() != t; t = t.getCause()) {
            String message = t.getMessage();
            if (message == null) {
                continue;
            }
            int at = message.indexOf(PREFIX);
            if (at < 0) {
                continue;
            }
            String rest = message.substring(at + PREFIX.length());
            int end = rest.indexOf(':');
            String name = end < 0 ? rest : rest.substring(0, end);
            try {
                return Status.valueOf(name.trim());
            } catch (IllegalArgumentException e) {
                return Status.ERR_IO;
            }
        }
        return null;
    }
}
