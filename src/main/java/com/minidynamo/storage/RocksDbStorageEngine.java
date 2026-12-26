package com.minidynamo.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.minidynamo.versioning.Record;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BinaryOperator;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteOptions;

/**
 * RocksDB JNI-backed engine for real runs (spec §3.3).
 *
 * <p>Uses 256-way key-striped locks for concurrent LWW read-modify-write {@link #merge} operations
 * and a compact binary record codec (with seamless fallback decoding for legacy JSON entries).
 */
public class RocksDbStorageEngine implements StorageEngine, Closeable {

    static {
        RocksDB.loadLibrary();
    }

    private static final byte BINARY_MAGIC = (byte) 0xD1;
    private static final int LOCK_STRIPES = 256;
    private static final ObjectMapper LEGACY_MAPPER = new ObjectMapper();

    private final RocksDB db;
    private final Options options;
    private final WriteOptions writeOptions;
    private final boolean syncWrites;
    private final ReentrantLock[] stripes;

    public RocksDbStorageEngine(Path directory) {
        this(directory, false);
    }

    public RocksDbStorageEngine(Path directory, boolean syncWrites) {
        this.syncWrites = syncWrites;
        this.stripes = new ReentrantLock[LOCK_STRIPES];
        for (int i = 0; i < LOCK_STRIPES; i++) {
            this.stripes[i] = new ReentrantLock();
        }
        try {
            directory.toFile().mkdirs();
            this.options = new Options()
                    .setCreateIfMissing(true)
                    .setIncreaseParallelism(Math.max(2, Runtime.getRuntime().availableProcessors()));
            this.writeOptions = new WriteOptions().setSync(syncWrites);
            this.db = RocksDB.open(options, directory.toString());
        } catch (RocksDBException e) {
            throw new IllegalStateException("Failed to open RocksDB at " + directory, e);
        }
    }

    @Override
    public Optional<Record> get(String key) {
        try {
            byte[] raw = db.get(bytes(key));
            return raw == null ? Optional.empty() : Optional.of(deserialize(raw));
        } catch (RocksDBException e) {
            throw new IllegalStateException("RocksDB get failed for key " + key, e);
        }
    }

    @Override
    public void put(String key, Record record) {
        try {
            db.put(writeOptions, bytes(key), serialize(record));
        } catch (RocksDBException e) {
            throw new IllegalStateException("RocksDB put failed for key " + key, e);
        }
    }

    @Override
    public Record merge(String key, Record incoming, BinaryOperator<Record> resolver) {
        ReentrantLock lock = stripeFor(key);
        lock.lock();
        try {
            byte[] keyBytes = bytes(key);
            byte[] raw = db.get(keyBytes);
            Record current = raw == null ? null : deserialize(raw);
            Record winner = current == null ? incoming : resolver.apply(incoming, current);
            if (winner != current) {
                db.put(writeOptions, keyBytes, serialize(winner));
            }
            return winner;
        } catch (RocksDBException e) {
            throw new IllegalStateException("RocksDB merge failed for key " + key, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Map<String, Record> entries() {
        Map<String, Record> out = new HashMap<>();
        try (RocksIterator it = db.newIterator()) {
            for (it.seekToFirst(); it.isValid(); it.next()) {
                out.put(new String(it.key(), StandardCharsets.UTF_8), deserialize(it.value()));
            }
        }
        return Map.copyOf(out);
    }

    @Override
    public void remove(String key) {
        ReentrantLock lock = stripeFor(key);
        lock.lock();
        try {
            db.delete(writeOptions, bytes(key));
        } catch (RocksDBException e) {
            throw new IllegalStateException("RocksDB delete failed for key " + key, e);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public long keyCount() {
        try {
            return db.getLongProperty("rocksdb.estimate-num-keys");
        } catch (RocksDBException e) {
            return -1;
        }
    }

    @Override
    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("syncWrites", syncWrites);
        for (String prop : new String[] {
            "rocksdb.estimate-num-keys",
            "rocksdb.cur-size-all-mem-tables",
            "rocksdb.total-sst-files-size",
            "rocksdb.num-running-compactions"
        }) {
            try {
                out.put(prop.substring("rocksdb.".length()), db.getLongProperty(prop));
            } catch (RocksDBException ignored) {
                // optional property
            }
        }
        return out;
    }

    @Override
    public void close() {
        db.close();
        writeOptions.close();
        options.close();
    }

    private ReentrantLock stripeFor(String key) {
        int h = key.hashCode();
        h ^= (h >>> 16);
        return stripes[h & (LOCK_STRIPES - 1)];
    }

    private static byte[] bytes(String key) {
        return key.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Compact binary layout:
     * [1B magic=0xD1][1B deleted][8B lamportTs][4B coordIdLen][coordId UTF-8][4B valLen (-1 if null)][val bytes]
     */
    static byte[] serialize(Record record) {
        byte[] coord = record.coordinatorId() == null
                ? new byte[0]
                : record.coordinatorId().getBytes(StandardCharsets.UTF_8);
        byte[] val = record.value();
        int valLen = val == null ? -1 : val.length;
        int total = 1 + 1 + 8 + 4 + coord.length + 4 + (val == null ? 0 : val.length);
        ByteBuffer buf = ByteBuffer.allocate(total);
        buf.put(BINARY_MAGIC);
        buf.put((byte) (record.deleted() ? 1 : 0));
        buf.putLong(record.lamportTs());
        buf.putInt(coord.length);
        buf.put(coord);
        buf.putInt(valLen);
        if (val != null) {
            buf.put(val);
        }
        return buf.array();
    }

    static Record deserialize(byte[] raw) {
        if (raw.length > 0 && raw[0] == BINARY_MAGIC) {
            ByteBuffer buf = ByteBuffer.wrap(raw);
            buf.get(); // magic
            boolean deleted = buf.get() != 0;
            long lamportTs = buf.getLong();
            int coordLen = buf.getInt();
            byte[] coordBytes = new byte[coordLen];
            buf.get(coordBytes);
            String coordId = new String(coordBytes, StandardCharsets.UTF_8);
            int valLen = buf.getInt();
            byte[] val = null;
            if (valLen >= 0) {
                val = new byte[valLen];
                buf.get(val);
            }
            return new Record(val, lamportTs, coordId, deleted);
        }
        // Backward compatibility with legacy JSON-serialized RocksDB entries.
        try {
            return LEGACY_MAPPER.readValue(raw, Record.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
