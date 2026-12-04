package com.phlow.neo4j.backup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.phlow.neo4j.backup.cli.ArtifactAssembler;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.neo4j.dbms.archive.backup.BackupDescription;
import org.neo4j.dbms.archive.backup.BackupZstdFormatV2;
import org.neo4j.io.fs.OutputStreamWritableChannel;
import org.neo4j.kernel.database.DatabaseIdFactory;
import org.neo4j.dbms.archive.ArchiveFormat;
import org.neo4j.dbms.archive.MagicSignature;
import org.neo4j.storageengine.api.StoreId;

class BackupArtifactTest {

    @TempDir
    Path dir;

    @Test
    void artifactRoundTripsThroughTheNativeBackupFormat() throws Exception {
        byte[] storeId = serializeStoreId(StoreId.generateNew("standard-record-storage", "record", 1, 0));
        UUID databaseId = UUID.randomUUID();
        LocalDateTime backupTime = LocalDateTime.now(ZoneOffset.UTC).withNano(0);
        BackupDescription description = new BackupDescription(
                "app",
                StoreId.deserialize(new org.neo4j.io.fs.InputStreamReadableChannel(
                        new ByteArrayInputStream(storeId))),
                DatabaseIdFactory.from(databaseId),
                backupTime,
                false,
                true,
                true,
                0L,
                42L);

        ByteArrayOutputStream tar = new ByteArrayOutputStream();
        try (TarArchiveOutputStream out = new TarArchiveOutputStream(tar)) {
            addEntry(out, "./", null);
            addEntry(out, "./neostore", "store-bytes");
            addEntry(out, "./transactions/log-0.log", "log-bytes");
        }

        Path artifact = dir.resolve("app.backup");
        long written = ArtifactAssembler.assemble(
                artifact, description, true, 2L, 20L, List.of(tar.toByteArray()).iterator());
        assertThat(written).isEqualTo(tar.size());

        BackupDescription read = ArtifactAssembler.readDescription(artifact);
        assertThat(read.getDatabaseName()).isEqualTo("app");
        assertThat(read.getDatabaseId().uuid()).isEqualTo(databaseId);
        assertThat(read.getStoreId()).isEqualTo(description.getStoreId());
        assertThat(read.getBackupTime()).isEqualTo(backupTime);
        assertThat(read.isRecovered()).isFalse();
        assertThat(read.isCompressed()).isTrue();
        assertThat(read.isFull()).isTrue();
        assertThat(read.getHighestAppendIndex()).isEqualTo(42L);

        try (InputStream raw = Files.newInputStream(artifact);
                TarArchiveInputStream in = new TarArchiveInputStream(
                        bodyAfterMagic(raw))) {
            assertThat(nextName(in)).isEqualTo("./");
            assertThat(nextEntry(in, "./neostore")).isEqualTo("store-bytes");
            assertThat(nextEntry(in, "./transactions/log-0.log")).isEqualTo("log-bytes");
        }
    }
    private static InputStream bodyAfterMagic(InputStream raw) throws IOException {
        raw.skipNBytes(MagicSignature.of(ArchiveFormat.BACKUP_PREFIX + "ZV2").getBytes().length);
        InputStream body = new BackupZstdFormatV2().decompressAndDescribe(raw).inputStream();
        var meta = new java.io.DataInputStream(body);
        meta.readInt();
        meta.readLong();
        meta.readLong();
        return body;
    }

    @Test
    void assembleLeavesNoPartialArtifactWhenTheStreamFails() throws Exception {
        Path target = dir.resolve("app.backup");
        BackupDescription description = new BackupDescription(
                "app", StoreId.UNKNOWN, DatabaseIdFactory.from(UUID.randomUUID()),
                LocalDateTime.now(ZoneOffset.UTC), false, true, true, 0L, 0L);
        java.util.Iterator<byte[]> chunks = new java.util.Iterator<>() {
            private int calls;

            @Override
            public boolean hasNext() {
                return calls < 2;
            }

            @Override
            public byte[] next() {
                if (calls++ == 0) {
                    return new byte[] {1, 2, 3};
                }
                throw new IllegalStateException("stream broke");
            }
        };

        assertThatThrownBy(() -> ArtifactAssembler.assemble(target, description, true, 1L, 3L, chunks))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("stream broke");
        assertThat(target).doesNotExist();
        try (var files = Files.list(dir)) {
            assertThat(files.map(p -> p.getFileName().toString()).toList())
                    .noneMatch(name -> name.endsWith(".tmp"));
        }
    }

    @Test
    void assembleRefusesToOverwrite(@TempDir Path other) throws Exception {
        Path target = other.resolve("app.backup");
        Files.createFile(target);
        BackupDescription description = new BackupDescription(
                "app", StoreId.UNKNOWN, DatabaseIdFactory.from(UUID.randomUUID()),
                LocalDateTime.now(ZoneOffset.UTC), false, true, true, 0L, 0L);
        assertThatThrownBy(() -> ArtifactAssembler.assemble(
                target, description, true, 0L, 0L, List.of(new byte[0]).iterator()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Refusing to overwrite");
    }

    private static byte[] serializeStoreId(StoreId storeId) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        storeId.serialize(new OutputStreamWritableChannel(out));
        return out.toByteArray();
    }

    private static void addEntry(TarArchiveOutputStream out, String name, String content) throws IOException {
        TarArchiveEntry entry = new TarArchiveEntry(name);
        if (content != null) {
            entry.setSize(content.length());
            out.putArchiveEntry(entry);
            out.write(content.getBytes(StandardCharsets.UTF_8));
        } else {
            out.putArchiveEntry(entry);
        }
        out.closeArchiveEntry();
    }

    private static String nextName(TarArchiveInputStream in) throws IOException {
        TarArchiveEntry entry = in.getNextEntry();
        return entry == null ? null : entry.getName();
    }

    private static String nextEntry(TarArchiveInputStream in, String name) throws IOException {
        TarArchiveEntry entry = in.getNextEntry();
        assertThat(entry).withFailMessage("missing entry " + name).isNotNull();
        assertThat(entry.getName()).isEqualTo(name);
        return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
}
