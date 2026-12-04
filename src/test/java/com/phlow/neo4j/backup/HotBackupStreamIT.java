package com.phlow.neo4j.backup;

import static org.assertj.core.api.Assertions.assertThat;

import com.phlow.neo4j.backup.cli.ArtifactAssembler;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;
import org.neo4j.dbms.archive.ArchiveInput;
import org.neo4j.dbms.archive.DumpFormatSelector;
import org.neo4j.dbms.archive.Loader;
import org.neo4j.dbms.archive.backup.BackupDescription;
import org.neo4j.dbms.archive.backup.BackupZstdFormatV2;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Result;
import org.neo4j.graphdb.Transaction;
import org.neo4j.dbms.archive.ArchiveFormat;
import org.neo4j.dbms.archive.MagicSignature;
import org.neo4j.io.fs.DefaultFileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.kernel.api.procedure.GlobalProcedures;
import org.neo4j.kernel.internal.GraphDatabaseAPI;

/**
 * backup.stream over the embedded kernel: the streamed artifact is a native .backup file that
 * neo4j-admin database load (Loader) accepts, and the restored database comes up with the data.
 */
class HotBackupStreamIT {

    @TempDir
    Path home;

    @TempDir
    Path out;

    @TempDir
    Path restoreHome;

    @Test
    void streamedArtifactLoadsIntoAFreshDatabase() throws Exception {
        int nodes = 100;
        Path artifact = out.resolve("neo4j.backup");
        DatabaseManagementService dbms = new DatabaseManagementServiceBuilder(home).build();
        try {
            GraphDatabaseService db = dbms.database("neo4j");
            ((GraphDatabaseAPI) db)
                    .getDependencyResolver()
                    .resolveDependency(GlobalProcedures.class)
                    .registerProcedure(BackupProcedures.class);
            try (Transaction tx = db.beginTx()) {
                for (int i = 0; i < nodes; i++) {
                    tx.execute("CREATE (:W {id: $i})", Map.of("i", i));
                }
                tx.commit();
            }

            try (Transaction tx = db.beginTx()) {
                Result result = tx.execute(
                        "CALL backup.stream('neo4j') YIELD database, storeId, databaseId, backupTime, "
                                + "checkpointAppendIndex, highestAppendIndex, fileCount, byteCount, bytes");
                // Assemble while the transaction is open: the store-copy lock is held until the
                // result is consumed or closed.
                assertThat(result.hasNext()).isTrue();
                Map<String, Object> meta = result.next();
                BackupDescription description = ArtifactAssembler.description(
                        "neo4j",
                        (byte[]) meta.get("storeId"),
                        (String) meta.get("databaseId"),
                        (String) meta.get("backupTime"),
                        true,
                        (long) meta.get("highestAppendIndex"));
                assertThat((long) meta.get("fileCount")).isPositive();
                long written = ArtifactAssembler.assemble(
                        artifact,
                        description,
                        true,
                        (long) meta.get("fileCount"),
                        (long) meta.get("byteCount"),
                        chunkIterator(result));
                assertThat(written).isPositive();
                tx.commit();
            }
        } finally {
            dbms.shutdown();
        }

        BackupDescription read = ArtifactAssembler.readDescription(artifact);
        assertThat(read.getDatabaseName()).isEqualTo("neo4j");
        assertThat(read.isFull()).isTrue();
        assertThat(read.isRecovered()).isFalse();
        assertThat(read.isCompressed()).isTrue();

        boolean sawStore = false;
        boolean sawLog = false;
        try (InputStream raw = Files.newInputStream(artifact);
                TarArchiveInputStream in = new TarArchiveInputStream(bodyAfterMagic(raw))) {
            TarArchiveEntry entry;
            while ((entry = in.getNextEntry()) != null) {
                if (entry.getName().equals("./neostore")) {
                    sawStore = true;
                }
                if (entry.getName().endsWith(".log") || entry.getName().contains("checkpoint")) {
                    sawLog = true;
                }
            }
        }
        assertThat(sawStore).isTrue();
        assertThat(sawLog).isTrue();

        Neo4jLayout layout = Neo4jLayout.of(restoreHome);
        DatabaseLayout restoreLayout = layout.databaseLayout("neo4j");
        // Loader needs the parents of both target directories, and the targets themselves absent
        Files.createDirectories(restoreLayout.databaseDirectory().getParent());
        Files.createDirectories(restoreLayout.getTransactionLogsDirectory().getParent());
        new Loader(new DefaultFileSystemAbstraction())
                .load(
                        restoreLayout,
                        false,
                        true,
                        in -> DumpFormatSelector.decompressWithBackupSupport(in, bd -> {}),
                        ArchiveInput.FileInput.of(new DefaultFileSystemAbstraction(), artifact));

        DatabaseManagementService restored = new DatabaseManagementServiceBuilder(restoreHome).build();
        // recovery replays the copied transaction log on first start
        try {
            long count = restored.database("neo4j")
                    .executeTransactionally(
                            "MATCH (n:W) RETURN count(n) AS c", Map.of(), r -> (Long) r.next().get("c"));
            assertThat(count).isEqualTo(nodes);
        } finally {
            restored.shutdown();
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

    private static Iterator<byte[]> chunkIterator(Result result) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return result.hasNext();
            }

            @Override
            public byte[] next() {
                Object value = result.next().get("bytes");
                return value == null ? new byte[0] : (byte[]) value;
            }
        };
    }
}
