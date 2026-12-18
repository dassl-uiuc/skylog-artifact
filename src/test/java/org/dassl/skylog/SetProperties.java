package org.dassl.skylog;

import java.util.Properties;

public class SetProperties {
    public static void setKafkaProperties(Properties props) {
        props.setProperty("log.kafka.poll.timeout.ms", "500");
        props.setProperty("auto.offset.reset", "earliest");
        props.setProperty("ack", "all");
        props.setProperty("max.poll.records", "500");
    }
}
