package org.dassl.skylog.broker;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class KafkaAdmin implements LogAdmin {
    private AdminClient admin;

    public KafkaAdmin(Properties prop) {
        admin = AdminClient.create(prop);
        // createStream("dummy", 1, (short) 1);  // optimize stream creation latency
    }

    @Override
    public Boolean createStream(String streamId, int shards, short replications) {
        return createStream(streamId, shards, replications, SkyLogAdmin.DISKLESS);
    }

    @Override
    public Boolean createStream(String streamId, int shards, short replications, boolean diskless) {
        try {
            if (diskless) replications = 1;
            NewTopic newTopic = new NewTopic(streamId, shards, replications);
            if (diskless)
                newTopic.configs(Map.of("diskless.enable", "true"));

            CreateTopicsResult result = admin.createTopics(Collections.singletonList(newTopic));

            result.all().get();
            return true;
        } catch (ExecutionException e) {
            // Creation is idempotent from SkyLog's point of view: a topic left behind by an earlier
            // attempt (e.g. a reconfiguration resumed after a controller failure) is what we want.
            if (e.getCause() instanceof TopicExistsException) {
                LOGGER.info("Topic {} already exists, treating as success", streamId);
                return true;
            }
            // Reconfigurations ask for RF 3; a smaller cluster (a single-broker test cluster)
            // gets as many replicas as it has brokers instead of failing the operation.
            if (e.getCause() instanceof InvalidReplicationFactorException) {
                int brokers = brokerCount();
                if (brokers > 0 && brokers < replications) {
                    LOGGER.warn("Topic {}: replication factor {} > {} broker(s); creating with RF {}",
                        streamId, replications, brokers, brokers);
                    return createStream(streamId, shards, (short) brokers, diskless);
                }
            }
            LOGGER.error("Error creating topic {}", streamId, e.getCause());
            return false;
        } catch (InterruptedException e) {
            throw new RuntimeException("Thread interrupted while creating topic " + streamId, e);
        }
    }

    private int brokerCount() {
        try {
            return admin.describeCluster().nodes().get().size();
        } catch (Exception e) {
            LOGGER.warn("Could not describe cluster", e);
            return -1;
        }
    }

    @Override
    public Set<String> getStreams() {
        ListTopicsResult topics = admin.listTopics();
        try {
            return topics.names().get();
        } catch (InterruptedException e) {
            LOGGER.error("Error listing topic", e.getCause());
            return Collections.emptySet();
        } catch (ExecutionException e) {
            throw new RuntimeException("Thread interrupted while listing topic", e);
        }
    }

    @Override
    public void close() {
        admin.close();
    }

    static {
        LogAdmin.register("kafka", KafkaAdmin::new);
    }
}
