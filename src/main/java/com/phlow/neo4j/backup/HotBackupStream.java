package com.phlow.neo4j.backup;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Turns a {@link HotBackupSnapshot} into procedure rows for backup.stream: one metadata row, then the
 * snapshot's tar body in ~1 MiB chunks. The store-copy lock stays held until the stream is closed.
 */
public final class HotBackupStream {
    static final int CHUNK_SIZE = 1 << 20;
    private static final int BLOCK_SIZE = 64 * 1024;

    /** Procedure output: the first row carries the metadata, the rest carry tar bytes. */
    public static final class Row {
        public String database;
        public byte[] storeId;
        public String databaseId;
        public String backupTime;
        public Long checkpointAppendIndex;
        public Long highestAppendIndex;
        public Long fileCount;
        public Long byteCount;
        public byte[] bytes;
    }

    private HotBackupStream() {}

    /** Streams the snapshot; closing the returned stream releases the store-copy lock. */
    public static Stream<Row> stream(HotBackupSnapshot snapshot) {
        RowIterator iterator = new RowIterator(snapshot, snapshot.storeEntries());
        Spliterator<Row> spliterator = Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED);
        return StreamSupport.stream(spliterator, false).onClose(iterator::closeQuietly);
    }

    private static final class RowIterator implements Iterator<Row> {
        private final HotBackupSnapshot snapshot;
        private final List<HotBackupSnapshot.Entry> storeEntries;
        private List<HotBackupSnapshot.Entry> entries;
        private boolean logEntriesLoaded;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream(CHUNK_SIZE + BLOCK_SIZE);
        private final TarEntryWriter tar = new TarEntryWriter(buffer);
        private final byte[] block = new byte[BLOCK_SIZE];
        private int entryIndex;
        private InputStream current;
        private long remaining;
        private long entryBytes;
        private boolean metaSent;
        private boolean tarFinished;
        private boolean closed;

        RowIterator(HotBackupSnapshot snapshot, List<HotBackupSnapshot.Entry> storeEntries) {
            this.snapshot = snapshot;
            this.storeEntries = storeEntries;
            this.entries = storeEntries;
        }

        @Override
        public boolean hasNext() {
            return !closed && (!metaSent || buffer.size() > 0 || !tarFinished);
        }

        @Override
        public Row next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            try {
                if (!metaSent) {
                    metaSent = true;
                    return metaRow();
                }
                while (buffer.size() < CHUNK_SIZE && !tarFinished) {
                    pump();
                }
                byte[] chunk = buffer.toByteArray();
                buffer.reset();
                Row row = new Row();
                row.database = snapshot.database();
                row.bytes = chunk;
                return row;
            } catch (IOException | RuntimeException e) {
                closeQuietly();
                throw e instanceof IOException io ? new UncheckedIOException(io) : (RuntimeException) e;
            }
        }

        /** Advances the tar by one block, one entry, or the trailer. */
        private void pump() throws IOException {
            while (true) {
                if (remaining > 0) {
                    int read = current.read(block, 0, (int) Math.min(remaining, block.length));
                    if (read <= 0) {
                        throw new IOException("File shrank while streaming");
                    }
                    tar.write(block, 0, read);
                    remaining -= read;
                    return;
                }
                if (current != null) {
                    current.close();
                    current = null;
                    tar.endFile(entryBytes);
                }
                if (entryIndex >= entries.size()) {
                    if (!logEntriesLoaded) {
                        // Every store entry has been streamed: only now read the log bound and append
                        // the log entries, so the copied log covers pages evicted during the copy.
                        logEntriesLoaded = true;
                        entries = snapshot.logEntries();
                        entryIndex = 0;
                        continue;
                    }
                    tar.finish();
                    tarFinished = true;
                    return;
                }
                HotBackupSnapshot.Entry e = entries.get(entryIndex++);
                if (e.directory()) {
                    tar.addDirectory(e.root(), e.path());
                    continue;
                }
                entryBytes = e.limit() == HotBackupSnapshot.WHOLE_FILE
                        ? java.nio.file.Files.size(e.path())
                        : e.limit();
                tar.startFile(e.root(), e.path(), entryBytes);
                current = java.nio.file.Files.newInputStream(e.path());
                remaining = entryBytes;
                return;
            }
        }

        private Row metaRow() {
            Row row = new Row();
            row.database = snapshot.database();
            row.storeId = snapshot.storeId();
            row.databaseId = snapshot.databaseId().toString();
            row.backupTime = snapshot.backupTime().toString();
            row.checkpointAppendIndex = snapshot.checkpointAppendIndex();
            row.highestAppendIndex = snapshot.highestAppendIndex();
            row.fileCount = snapshot.fileCount();
            row.byteCount = snapshot.contentBytes();
            return row;
        }

        void closeQuietly() {
            try {
                close();
            } catch (IOException | RuntimeException ignored) {
                // the stream is already failing or done; the lock release is best effort from here
            }
        }

        private void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            IOException failure = null;
            try {
                if (current != null) {
                    current.close();
                }
            } catch (IOException e) {
                failure = e;
            }
            try {
                tar.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                }
            }
            snapshot.close();
            if (failure != null) {
                throw failure;
            }
        }
    }

}
