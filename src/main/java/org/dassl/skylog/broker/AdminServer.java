package org.dassl.skylog.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.Set;

@SpringBootApplication
@RestController
@RequestMapping("/admin")
public class AdminServer {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(AdminServer.class);
    
    private final SkyLogAdmin skyLogAdmin;
    
    public AdminServer() {
        this.skyLogAdmin = new SkyLogAdmin();
    }
    
    public AdminServer(SkyLogAdmin skyLogAdmin) {
        this.skyLogAdmin = skyLogAdmin;
    }
    
    @Bean
    public SkyLogAdmin skyLogAdmin() {
        return skyLogAdmin;
    }
    
    @PostMapping("/streams")
    public ResponseEntity<?> createStream(@RequestBody CreateStreamRequest request) {
        try {
            LOGGER.info("Creating stream: cloud={}, streamId={}, shards={}, replications={}", 
                request.cloud, request.streamId, request.shards, request.replications);
            
            Boolean result = skyLogAdmin.createStream(
                request.cloud, 
                request.streamId, 
                request.shards, 
                request.replications,
                true,  // should create zk nodes for a new stream
                SkyLogAdmin.DISKLESS
            );
            
            return ResponseEntity.ok(Map.of("success", result));
            
        } catch (Exception e) {
            LOGGER.error("Error creating stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }
    
    @GetMapping("/streams")
    public ResponseEntity<?> listStreams(@RequestParam String cloud) {
        try {
            LOGGER.info("Listing streams for cloud: {}", cloud);
            
            Set<String> streams = skyLogAdmin.listStreams(cloud);
            
            return ResponseEntity.ok(Map.of("streams", streams));
            
        } catch (Exception e) {
            LOGGER.error("Error listing streams", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }
    
    @PostMapping("/streams/dup")
    public ResponseEntity<?> dupStream(@RequestBody DupStreamRequest request) {
        try {
            LOGGER.info("Duplicating stream: srcCloud={}, dstCloud={}, streamId={}, shardId={}, startReplicator={}, orderBatchSize={}, fail={}",
                request.srcCloud, request.dstCloud, request.streamId, request.shardId, request.startReplicator,
                request.orderBatchSize, request.fail);

            Boolean result = skyLogAdmin.dupStream(
                request.srcCloud,
                request.dstCloud,
                request.streamId,
                request.shardId,
                request.startReplicator,
                request.orderBatchSize,
                request.fail
            );

            return ResponseEntity.ok(Map.of("success", result));

        } catch (Exception e) {
            LOGGER.error("Error duplicating stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }
    
    @PostMapping("/streams/move")
    public ResponseEntity<?> moveStream(@RequestBody MoveStreamRequest request) {
        try {
            LOGGER.info("Moving stream: srcCloud={}, dstCloud={}, streamId={}, shardId={}", 
                request.srcCloud, request.dstCloud, request.streamId, request.shardId);
            
            Boolean result = skyLogAdmin.moveStream(
                request.srcCloud, 
                request.dstCloud, 
                request.streamId, 
                request.shardId
            );
            
            return ResponseEntity.ok(Map.of("success", result));
            
        } catch (Exception e) {
            LOGGER.error("Error moving stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }
    
    @PostMapping("/streams/collapse")
    public ResponseEntity<?> collapseStream(@RequestBody CollapseStreamRequest request) {
        try {
            LOGGER.info("Collapsing stream: srcCloud={}, dstCloud={}, streamId={}, shardId={}",
                request.srcCloud, request.dstCloud, request.streamId, request.shardId);

            Boolean result = skyLogAdmin.collapseStream(
                request.srcCloud,
                request.dstCloud,
                request.streamId,
                request.shardId
            );

            return ResponseEntity.ok(Map.of("success", result));

        } catch (Exception e) {
            LOGGER.error("Error collapsing stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/streams/seal")
    public ResponseEntity<?> sealStream(@RequestBody SealStreamRequest request) {
        try {
            LOGGER.info("Sealing stream: streamId={}, shardId={}",
                request.streamId, request.shardId);

            Boolean result = skyLogAdmin.sealUnsealStream(
                request.streamId,
                request.shardId,
                AdminOp.SEAL
            );

            return ResponseEntity.ok(Map.of("success", result));

        } catch (Exception e) {
            LOGGER.error("Error sealing stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/streams/unseal")
    public ResponseEntity<?> unsealStream(@RequestBody UnsealStreamRequest request) {
        try {
            LOGGER.info("Unsealing stream: streamId={}, shardId={}",
                request.streamId, request.shardId);

            Boolean result = skyLogAdmin.sealUnsealStream(
                request.streamId,
                request.shardId,
                AdminOp.UNSEAL
            );

            return ResponseEntity.ok(Map.of("success", result));

        } catch (Exception e) {
            LOGGER.error("Error unsealing stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/streams/recover")
    public ResponseEntity<?> recoverStream(@RequestBody RecoverStreamRequest request) {
        try {
            LOGGER.info("Recovering stream: failCloud={}, streamId={}, shardId={}",
                request.failCloud, request.streamId, request.shardId);

            Boolean result = skyLogAdmin.recoverStream(
                request.failCloud,
                request.streamId,
                request.shardId
            );

            return ResponseEntity.ok(Map.of("success", result));

        } catch (Exception e) {
            LOGGER.error("Error recovering stream", e);
            return ResponseEntity.internalServerError()
                .body(Map.of("error", e.getMessage()));
        }
    }
    
    // Request DTOs
    public static class CreateStreamRequest {
        public String cloud;
        public String streamId;
        public int shards;
        public short replications;
    }
    
    public static class DupStreamRequest {
        public String srcCloud;
        public String dstCloud;
        public String streamId;
        public int shardId;
        public boolean startReplicator;
        /** Order-ref batch size passed to the OrderReplicator (-b); 0 = replicator default. */
        public int orderBatchSize;
        /**
         * Fault injection for Fig 13(a): when true the controller halts right after all appenders
         * have ACKed the DUP (before the D record is appended). On restart it resumes the
         * reconfiguration from the persisted progress.
         */
        public boolean fail;
    }
    
    public static class MoveStreamRequest {
        public String srcCloud;
        public String dstCloud;
        public String streamId;
        public int shardId;
    }
    
    public static class CollapseStreamRequest {
        public String srcCloud;
        public String dstCloud;
        public String streamId;
        public int shardId;
    }

    public static class SealStreamRequest {
        public String streamId;
        public int shardId;
    }

    public static class UnsealStreamRequest {
        public String streamId;
        public int shardId;
    }

    public static class RecoverStreamRequest {
        public String failCloud;
        public String streamId;
        public int shardId;
    }

    public static void main(String[] args) {
        LOGGER.info("Starting SkyLog Admin Server...");
        SpringApplication.run(AdminServer.class, args);
    }
}
