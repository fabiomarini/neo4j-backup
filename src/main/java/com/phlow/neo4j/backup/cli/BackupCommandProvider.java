package com.phlow.neo4j.backup.cli;

import org.neo4j.cli.CommandProvider;
import org.neo4j.cli.CommandType;
import org.neo4j.cli.ExecutionContext;

/** Registers neo4j-admin database backup when this jar is on the neo4j-admin classpath (lib/). */
public class BackupCommandProvider implements CommandProvider {

    @Override
    public Object createCommand(ExecutionContext ctx) {
        return new DatabaseBackupCommand();
    }

    @Override
    public CommandType commandType() {
        return CommandType.BACKUP;
    }

    @Override
    public int getPriority() {
        return 100;
    }
}
