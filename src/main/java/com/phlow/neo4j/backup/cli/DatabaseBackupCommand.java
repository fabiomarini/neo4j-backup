package com.phlow.neo4j.backup.cli;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import org.neo4j.dbms.archive.backup.BackupDescription;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Value;
import org.neo4j.driver.Values;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/**
 * neo4j-admin database backup: pulls consistent snapshots from a running server over Bolt (the
 * backup.stream procedure of this plugin) and writes native &lt;database&gt;.backup artifacts.
 */
@Command(name = "backup", mixinStandardHelpOptions = true,
        description = "Hot backup of databases from a running server into .backup artifacts.")
public class DatabaseBackupCommand implements Callable<Integer> {

    @Option(names = "--from", defaultValue = "localhost:7687",
            description = "Address of the running server, host:port or scheme://host:port. Default: ${DEFAULT-VALUE}")
    private String from;

    @Option(names = "--database",
            description = "Database to back up; repeatable. '*' selects every online database.")
    private List<String> database = new ArrayList<>();

    @Option(names = "--all", description = "Back up every online database, including system.")
    private boolean all;

    @Option(names = "--to-path", required = true,
            description = "Directory the <database>.backup artifacts are written to.")
    private java.nio.file.Path toPath;

    @Option(names = "--compress", arity = "0..1", fallbackValue = "true", defaultValue = "true",
            description = "Compress the artifacts with ZSTD. Default: true")
    private boolean compress;

    @Option(names = "--user", defaultValue = "neo4j", description = "User to authenticate as. Default: neo4j")
    private String user;

    @Option(names = "--password", arity = "0..1",
            description = "Password; falls back to the NEO4J_PASSWORD environment variable.")
    private String password;

    @Override
    public Integer call() {
        String secret = password != null && !password.isEmpty() ? password : System.getenv("NEO4J_PASSWORD");
        if (secret == null) {
            System.err.println("No password: pass --password or set NEO4J_PASSWORD.");
            return 1;
        }
        List<String> requested = all || database.contains("*") ? null : List.copyOf(database);
        if (requested != null && requested.isEmpty()) {
            System.err.println("Nothing to do: pass --database, --all, or --database='*'.");
            return 1;
        }
        String uri = from.contains("://") ? from : "bolt://" + from;
        Config config = Config.builder()
                .withConnectionTimeout(30, TimeUnit.SECONDS)
                .build();
        try (Driver driver = GraphDatabase.driver(uri, AuthTokens.basic(user, secret), config)) {
            driver.verifyConnectivity();
            List<String> targets;
            try (Session session = systemSession(driver)) {
                targets = requested == null ? onlineDatabases(session) : requested;
            }
            if (targets.isEmpty()) {
                System.err.println("No online databases matched.");
                return 1;
            }
            for (String db : targets) {
                backupOne(driver, db);
            }
            return 0;
        } catch (Exception e) {
            System.err.println("neo4j-admin database backup failed: " + e.getMessage());
            return 1;
        }
    }

    private void backupOne(Driver driver, String db) throws IOException {
        java.nio.file.Path target = toPath.resolve(db + ArtifactAssembler.BACKUP_EXTENSION);
        long started = System.nanoTime();
        try (Session session = systemSession(driver)) {
            Result result = session.run(
                    "CALL backup.stream($name) YIELD database, storeId, databaseId, backupTime, "
                            + "checkpointAppendIndex, highestAppendIndex, fileCount, byteCount, bytes",
                    Values.parameters("name", db));
            if (!result.hasNext()) {
                throw new IOException("backup.stream('" + db + "') returned no rows");
            }
            Record meta = result.next();
            BackupDescription description = ArtifactAssembler.description(
                    db,
                    meta.get("storeId").asByteArray(),
                    meta.get("databaseId").asString(),
                    meta.get("backupTime").asString(),
                    compress,
                    meta.get("highestAppendIndex").asLong(-1L));
            long written = ArtifactAssembler.assemble(
                    target,
                    description,
                    compress,
                    meta.get("fileCount").asLong(0L),
                    meta.get("byteCount").asLong(0L),
                    chunks(result));
            long millis = (System.nanoTime() - started) / 1_000_000;
            System.out.printf("Backup of '%s' written to %s (%d bytes, %d ms)%n", db, target, written, millis);
        }
    }

    private static Iterator<byte[]> chunks(Result result) {
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return result.hasNext();
            }

            @Override
            public byte[] next() {
                Value value = result.next().get("bytes");
                return value.isNull() ? new byte[0] : value.asByteArray();
            }
        };
    }

    private static Session systemSession(Driver driver) {
        return driver.session(SessionConfig.builder().withDatabase("system").withFetchSize(4).build());
    }

    private static List<String> onlineDatabases(Session session) {
        List<String> names = new ArrayList<>();
        session.run("SHOW DATABASES YIELD name, currentStatus WHERE currentStatus = 'online'")
                .forEachRemaining(r -> names.add(r.get("name").asString()));
        return names;
    }

}
