package org.dassl.skylog;

import lombok.Data;
import lombok.RequiredArgsConstructor;

import java.io.*;

@Data
@RequiredArgsConstructor(staticName = "of")
public class SkyLogOrderInfo implements Serializable {
    private final String clientId;
    private final long clientSeq;

    public byte[] serialize() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        serialize(dos);
        return bos.toByteArray();
    }

    public void serialize(DataOutputStream dos) throws IOException {
        dos.writeUTF(clientId);
        dos.writeLong(clientSeq);
    }

    public static SkyLogOrderInfo deserialize(byte[] data) throws IOException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bis);
        return deserialize(dis);
    }

    public static SkyLogOrderInfo deserialize(DataInputStream dis) throws IOException {
        String clientId = dis.readUTF();
        long clientSeq = dis.readLong();
        return new SkyLogOrderInfo(clientId, clientSeq);
    }

    public boolean isAdmin() {
        return this.clientSeq == -1L && this.clientId.equals("ADMIN");
    }
}
