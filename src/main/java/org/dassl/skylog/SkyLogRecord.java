package org.dassl.skylog;

import lombok.Data;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.io.*;

@Data
@RequiredArgsConstructor(staticName = "of")
public class SkyLogRecord implements Serializable {
    
    /**
     * A: Attention
     * B: Break
     * C: Conclude
     * D: Dup
     * E: End
     */
    public enum Type {
        RECORD((byte) 0), A((byte) 1), B((byte) 2), C((byte) 3), D((byte) 4), E((byte) 5);

        private final byte value;

        Type(byte value) {
            this.value = value;
        }

        public byte getValue() {
            return value;
        }

        public static Type fromValue(byte value) {
            for (Type type : Type.values()) {
                if (type.value == value) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unknown type value: " + value);
        }
    }

    @Getter private final String clientId;
    @Getter private final long clientSeq;
    @Getter private final Type type;
    @Getter private final byte[] payloads;

    public static SkyLogRecord empty() {
        return SkyLogRecord.of(null, 0, Type.RECORD, null);
    }

    public byte[] serialize() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);

        dos.writeUTF(clientId);
        dos.writeLong(clientSeq);
        dos.writeByte(type.getValue());
        dos.writeInt(payloads.length);
        dos.write(payloads);

        return  bos.toByteArray();
    }

    public static SkyLogRecord deserialize(byte[] data) throws IOException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bis);

        String clientId = dis.readUTF();
        long clientSeq = dis.readLong();
        Type type = Type.fromValue(dis.readByte());
        int payloadLen = dis.readInt();
        byte[] payloads = new byte[payloadLen];
        dis.readFully(payloads);

        return new SkyLogRecord(clientId, clientSeq, type, payloads);
    }

    public static SkyLogOrderInfo extractOrderInfo(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        String clientId = dis.readUTF();
        long clientSeq = dis.readLong();

        return SkyLogOrderInfo.of(clientId, clientSeq);
    }

    public static byte[] extractPayloads(byte[] data) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(data));
        dis.readUTF(); // clientId
        dis.readLong(); // clientSeq
        dis.readByte(); // type
        int payloadLen = dis.readInt();
        byte[] payloads = new byte[payloadLen];
        dis.readFully(payloads);

        return payloads;
    }
}
