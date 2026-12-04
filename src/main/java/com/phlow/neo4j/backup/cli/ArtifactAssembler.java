package com.phlow.neo4j.backup.cli;

import java.io.ByteArrayInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Iterator;
import java.util.UUID;
import org.neo4j.dbms.archive.backup.BackupCompressionFormat;
import org.neo4j.dbms.archive.backup.BackupDescription;
import org.neo4j.dbms.archive.backup.BackupFormatSelector;
import org.neo4j.io.fs.InputStreamReadableChannel;
import org.neo4j.kernel.database.DatabaseIdFactory;
import org.neo4j.storageengine.api.StoreId;

/** Assembles a streamed backup into a native &lt;database&gt;.backup artifact (BZV2 / BTV2). */
public final class ArtifactAssembler {

    public static final String BACKUP_EXTENSION = ".backup";

    private ArtifactAssembler() {}

    /**
     * Rebuilds the artifact manifest from the metadata row of backup.stream. recovered=false: the
     * restored database replays the copied transaction log when it is first started.
     */
    public static BackupDescription description(
            String database, byte[] storeId, String databaseId, String backupTime, boolean compressed,
            long highestAppendIndex)
            throws IOException {
        StoreId id = StoreId.deserialize(new InputStreamReadableChannel(new ByteArrayInputStream(storeId)));
        UUID uuid = UUID.fromString(databaseId);
        LocalDateTime time = LocalDateTime.ofInstant(Instant.parse(backupTime), ZoneOffset.UTC);
        return new BackupDescription(database, id, DatabaseIdFactory.from(uuid), time, false, compressed, true, 0L,
                highestAppendIndex);
    }

    /**
     * Writes chunks into a new artifact; refuses to overwrite an existing file. Returns body bytes.
     * Compressed artifacts carry the dump size metadata (int 1, long files, long bytes) inside the
     * ZSTD stream, right after the manifest — the Loader reads it whenever the stream is a Zstd one.
     *
     * <p>The body is assembled in a temporary file next to the target and moved into place only after
     * it is complete. A failed or interrupted backup therefore never leaves a truncated
     * {@code <database>.backup} that a later run refuses to overwrite and an operator could mistake
     * for a valid artifact.
     */
    public static long assemble(
            Path target,
            BackupDescription description,
            boolean compress,
            long fileCount,
            long contentBytes,
            Iterator<byte[]> chunks)
            throws IOException {
        if (Files.exists(target)) {
            throw new IOException("Refusing to overwrite existing " + target);
        }
        Path parent = target.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path temp = target.resolveSibling(target.getFileName() + "-" + UUID.randomUUID() + ".tmp");
        try {
            BackupCompressionFormat format = BackupFormatSelector.selectWriteFormat(compress);
            format.setMetadata(description);
            long written = 0;
            try (OutputStream raw = Files.newOutputStream(temp, StandardOpenOption.CREATE_NEW);
                    OutputStream out = format.compress(raw)) {
                if (compress) {
                    DataOutputStream metadata = new DataOutputStream(out);
                    metadata.writeInt(1);
                    metadata.writeLong(fileCount);
                    metadata.writeLong(contentBytes);
                }
                while (chunks.hasNext()) {
                    byte[] chunk = chunks.next();
                    if (chunk.length > 0) {
                        out.write(chunk);
                        written += chunk.length;
                    }
                }
            }
            // Same directory, so this is a rename: the target appears only once it is complete, and
            // an existing target (created concurrently) makes the move fail rather than overwrite.
            Files.move(temp, target);
            return written;
        } finally {
            try {
                Files.deleteIfExists(temp);
            } catch (IOException ignored) {
                // best effort: a leftover temporary file is harmless, never mask the real outcome
            }
        }
    }

    /** Reads the manifest of an existing artifact. */
    public static BackupDescription readDescription(Path artifact) throws IOException {
        try (var fs = new org.neo4j.io.fs.DefaultFileSystemAbstraction()) {
            return BackupFormatSelector.readDescription(fs, artifact);
        }
    }

}
