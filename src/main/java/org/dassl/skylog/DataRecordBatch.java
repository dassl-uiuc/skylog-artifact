package org.dassl.skylog;

import lombok.Data;
import lombok.RequiredArgsConstructor;

import java.io.*;

@Data
@RequiredArgsConstructor(staticName = "of")
public class DataRecordBatch implements Serializable {
    private final byte[][] records;
    private final long batchNumber; 

    public byte[] serialize() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(bos);
        dos.writeLong(batchNumber); 
        dos.writeInt(records.length);
        for (byte[] record : records) {
            dos.writeInt(record.length);
            dos.write(record);
        }
        return bos.toByteArray();
    }

    public static DataRecordBatch deserialize(byte[] data) throws IOException {
        ByteArrayInputStream bis = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bis);
        long batchNumber = dis.readLong(); 
        int numRecords = dis.readInt();
        byte[][] records = new byte[numRecords][];
        for (int i = 0; i < numRecords; i++) {
            int recordLength = dis.readInt();
            records[i] = new byte[recordLength];
            dis.readFully(records[i]);
        }
        return new DataRecordBatch(records, batchNumber);
    }
}

