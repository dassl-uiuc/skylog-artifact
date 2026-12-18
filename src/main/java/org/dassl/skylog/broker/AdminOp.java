package org.dassl.skylog.broker;

public enum AdminOp {
    DUP("DUP"),
    DUP_ACK("DUP_ACK"),
    INIT_MOVE("INIT_MOVE"),
    INIT_MOVE_ACK("INIT_MOVE_ACK"),
    MOVE("MOVE"),
    MOVE_ACK("MOVE_ACK"),
    COLLAPSE("COLLAPSE"),
    COLLAPSE_ACK("COLLAPSE_ACK"),
    SEAL("SEAL"),
    SEAL_ACK("SEAL_ACK"),
    UNSEAL("UNSEAL"),
    UNSEAL_ACK("UNSEAL_ACK"),
    RECOVER("RECOVER"),
    RECOVER_ACK("RECOVER_ACK");

    private final String value;

    AdminOp(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    @Override
    public String toString() {
        return value;
    }

    public static AdminOp fromString(String value) {
        for (AdminOp op : AdminOp.values()) {
            if (op.value.equals(value)) {
                return op;
            }
        }
        throw new IllegalArgumentException("Unknown AdminOp: " + value);
    }

    public static AdminOp getExpectedAckOp(AdminOp operation) {
        switch (operation) {
            case DUP:
                return DUP_ACK;
            case INIT_MOVE:
                return INIT_MOVE_ACK;
            case MOVE:
                return MOVE_ACK;
            case COLLAPSE:
                return COLLAPSE_ACK;
            case SEAL:
                return SEAL_ACK;
            case UNSEAL:
                return UNSEAL_ACK;
            case RECOVER:
                return RECOVER_ACK;
            default:
                throw new IllegalArgumentException("No ACK operation defined for: " + operation);
        }
    }
}
