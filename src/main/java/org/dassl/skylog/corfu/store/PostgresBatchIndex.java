package org.dassl.skylog.corfu.store;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link BatchIndex} in PostgreSQL, the store Inkless uses for the same purpose.
 *
 * <p>One instance serves both replica sets. Their rows never collide -- the primary key carries
 * the set name, and each set numbers its own batches -- so there is no contention and no
 * cross-cloud coordination, only the latency of reaching the database. That asymmetry is real and
 * deliberate: a set in the far cloud pays a WAN crossing per batch, exactly as a broker distant
 * from its metadata store would.
 */
public final class PostgresBatchIndex implements BatchIndex {

    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresBatchIndex.class);

    private static final String DDL = """
            CREATE TABLE IF NOT EXISTS corfu_batches (
              stream         TEXT   NOT NULL,
              shard          INT    NOT NULL,
              set_name       TEXT   NOT NULL,
              epoch          BIGINT NOT NULL,
              batch_seq      BIGINT NOT NULL,
              object_key     TEXT   NOT NULL,
              first_position BIGINT NOT NULL,
              last_position  BIGINT NOT NULL,
              record_count   INT    NOT NULL,
              PRIMARY KEY (stream, shard, set_name, epoch, batch_seq)
            )""";

    /**
     * Idempotent on purpose. A batch is written to the object store before this row is inserted,
     * so a retry after a timeout can find the row already present; that is a duplicate report of
     * the same immutable fact, not a conflict.
     */
    private static final String INSERT = """
            INSERT INTO corfu_batches
              (stream, shard, set_name, epoch, batch_seq, object_key,
               first_position, last_position, record_count)
            VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT DO NOTHING""";

    private static final String SELECT = """
            SELECT set_name, epoch, batch_seq, object_key, first_position, last_position,
                   record_count
              FROM corfu_batches
             WHERE stream = ? AND shard = ? AND set_name = ? AND epoch >= ?
             ORDER BY epoch, batch_seq""";

    private final HikariDataSource pool;
    private final String streamId;
    private final int shardId;

    public PostgresBatchIndex(String jdbcUrl, String user, String password,
                              String streamId, int shardId, int poolSize) {
        this.streamId = streamId;
        this.shardId = shardId;

        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(jdbcUrl);
        cfg.setUsername(user);
        cfg.setPassword(password);
        // Sized to the uploads that can be in flight at once, since each one ends in an insert.
        cfg.setMaximumPoolSize(poolSize);
        cfg.setMinimumIdle(Math.min(2, poolSize));
        cfg.setPoolName("corfu-batch-index");
        // The insert sits on the append path, so a stuck connection must fail rather than hold an
        // append open indefinitely.
        cfg.setConnectionTimeout(10_000);
        cfg.setAutoCommit(true);
        this.pool = new HikariDataSource(cfg);

        try (Connection c = pool.getConnection(); Statement st = c.createStatement()) {
            st.execute(DDL);
        } catch (SQLException e) {
            throw new IllegalStateException("cannot prepare the batch index table", e);
        }
        LOGGER.info("batch index ready at {}", jdbcUrl);
    }

    @Override
    public void record(BatchRecord b) throws IOException {
        try (Connection c = pool.getConnection();
             PreparedStatement ps = c.prepareStatement(INSERT)) {
            ps.setString(1, streamId);
            ps.setInt(2, shardId);
            ps.setString(3, b.setName());
            ps.setLong(4, b.epoch());
            ps.setLong(5, b.batchSeq());
            ps.setString(6, b.objectKey());
            ps.setLong(7, b.firstPosition());
            ps.setLong(8, b.lastPosition());
            ps.setInt(9, b.recordCount());
            ps.executeUpdate();
        } catch (SQLException e) {
            // Propagated, not swallowed: the caller must not acknowledge records whose location
            // was never recorded, or a restart would lose the ability to serve them.
            throw new IOException("failed to record batch " + b.batchSeq()
                    + " for set " + b.setName(), e);
        }
    }

    @Override
    public List<BatchRecord> loadAll(String setName, long fromEpoch) throws IOException {
        List<BatchRecord> out = new ArrayList<>();
        try (Connection c = pool.getConnection();
             PreparedStatement ps = c.prepareStatement(SELECT)) {
            ps.setString(1, streamId);
            ps.setInt(2, shardId);
            ps.setString(3, setName);
            ps.setLong(4, fromEpoch);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(new BatchRecord(rs.getString(1), rs.getLong(2), rs.getLong(3),
                            rs.getString(4), rs.getLong(5), rs.getLong(6), rs.getInt(7)));
                }
            }
        } catch (SQLException e) {
            throw new IOException("failed to load the batch index for set " + setName, e);
        }
        LOGGER.info("loaded {} batches for set {} from epoch {}", out.size(), setName, fromEpoch);
        return out;
    }

    @Override
    public void close() {
        pool.close();
    }
}
