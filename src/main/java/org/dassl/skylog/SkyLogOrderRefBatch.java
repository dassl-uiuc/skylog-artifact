package org.dassl.skylog;

import lombok.Data;
import lombok.RequiredArgsConstructor;

import java.io.*;

@Data
@RequiredArgsConstructor(staticName = "of")
public class SkyLogOrderRefBatch implements Serializable {
    private final SkyLogOrderRef[] orderRefs;

    public byte[] serialize() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);

        dos.writeInt(orderRefs.length);
        for (SkyLogOrderRef orderRef : orderRefs) {
            orderRef.serialize(dos);
        }
        return bos.toByteArray();
    }

    public static SkyLogOrderRefBatch deserialize(byte[] data) throws IOException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bis);

        int length = dis.readInt();
        SkyLogOrderRef[] orderRefs = new SkyLogOrderRef[length];
        for (int i = 0; i < length; i++) {
            orderRefs[i] = SkyLogOrderRef.deserialize(dis);
        }
        return new SkyLogOrderRefBatch(orderRefs);
    }
}