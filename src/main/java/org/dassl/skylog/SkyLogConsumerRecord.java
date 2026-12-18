package org.dassl.skylog;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Data
@AllArgsConstructor(staticName = "of")
@NoArgsConstructor(force = true)
public class SkyLogConsumerRecord {
    private final String streamId;
    private final int shardId;
    @Setter private long offset;
    private final byte[] payloads;

    public static SkyLogConsumerRecord empty() { return new SkyLogConsumerRecord(); }
}
