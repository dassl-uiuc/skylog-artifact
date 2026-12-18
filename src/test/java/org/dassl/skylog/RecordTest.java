package org.dassl.skylog;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class RecordTest {
    @Test
    public void testSkyLogRecord() {
        SkyLogRecord record = SkyLogRecord.of("client_id", 42, SkyLogRecord.Type.RECORD, "test payload".getBytes());

        assertDoesNotThrow(() -> {
            byte[] payloadByte = record.serialize();
            SkyLogRecord record2 = SkyLogRecord.deserialize(payloadByte);

            assertEquals(record, record2);

            SkyLogOrderInfo orderInfo = SkyLogRecord.extractOrderInfo(payloadByte);
            assertEquals(SkyLogOrderInfo.of(record.getClientId(), record.getClientSeq()), orderInfo);
            assertArrayEquals(record.getPayloads(), SkyLogRecord.extractPayloads(payloadByte));
        });
    }

    @Test
    public void testSkyLogOrderInfo() {
        SkyLogOrderInfo orderInfo = SkyLogOrderInfo.of("client_id", 42);

        assertDoesNotThrow(() -> {
            byte[] payloadByte = orderInfo.serialize();
            SkyLogOrderInfo orderInfo2 = SkyLogOrderInfo.deserialize(payloadByte);

            assertEquals(orderInfo, orderInfo2);
        });
    }

    @Test
    public void testSkyLogOrderRefBatch() {
        SkyLogOrderRef[] orderRefs = {
            SkyLogOrderRef.of(SkyLogOrderInfo.of("client_1", 10), 1000L),
            SkyLogOrderRef.of(SkyLogOrderInfo.of("client_2", 20), 2000L),
            SkyLogOrderRef.of(SkyLogOrderInfo.of("client_3", 30), 3000L)
        };
        SkyLogOrderRefBatch batch = SkyLogOrderRefBatch.of(orderRefs);

        assertDoesNotThrow(() -> {
            byte[] payloadByte = batch.serialize();
            SkyLogOrderRefBatch batch2 = SkyLogOrderRefBatch.deserialize(payloadByte);

            assertEquals(batch, batch2);
            assertEquals(3, batch2.getOrderRefs().length);
            assertArrayEquals(orderRefs, batch2.getOrderRefs());
        });
    }
}
