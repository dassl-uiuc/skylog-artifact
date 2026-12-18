package org.dassl.skylog;

import lombok.Data;
import lombok.RequiredArgsConstructor;

import java.io.*;

@Data
@RequiredArgsConstructor(staticName = "of")
/*
 Reference from SkyLogOrderInfo to the kafka stream offset
 */
public class SkyLogOrderRef implements Serializable {
    private final SkyLogOrderInfo orderInfo;
    private final long offset;  // kafka offset

    public static SkyLogOrderRef admin(long offset) {
        return of(SkyLogOrderInfo.of("", -1L), offset);
    }

    public boolean isAdmin() {
        return this.orderInfo.isAdmin();
    }

    public byte[] serialize() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        serialize(dos);
        return bos.toByteArray();
    }

    public void serialize(DataOutputStream dos) throws IOException {
        orderInfo.serialize(dos);
        dos.writeLong(offset);
    }

    public static SkyLogOrderRef deserialize(byte[] data) throws IOException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bis);
        return deserialize(dis);
    }

    public static SkyLogOrderRef deserialize(DataInputStream dis) throws IOException {
        SkyLogOrderInfo orderInfo = SkyLogOrderInfo.deserialize(dis);
        long offset = dis.readLong();
        return new SkyLogOrderRef(orderInfo, offset);
    }
}