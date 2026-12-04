package com.phlow.neo4j.backup;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;

/**
 * Writes "./"-relative POSIX tar entries onto a caller-owned stream. Shared by the .dump writer and
 * the streaming snapshot. close() finishes the tar but never closes the underlying stream.
 */
final class TarEntryWriter {
    private static final int BUFFER_SIZE = 64 * 1024;

    private final TarArchiveOutputStream tar;
    private final byte[] buffer = new byte[BUFFER_SIZE];
    private long filesWritten;
    private long bytesWritten;
    private boolean finished;

    TarEntryWriter(OutputStream out) {
        this.tar = new TarArchiveOutputStream(out);
        this.tar.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
        this.tar.setBigNumberMode(TarArchiveOutputStream.BIGNUMBER_POSIX);
    }

    /** Adds a single directory entry "./" + root.relativize(dir) + "/" (root itself gives "./"). */
    void addDirectory(Path root, Path dir) throws IOException {
        String name = entryName(root, dir);
        TarArchiveEntry entry = new TarArchiveEntry(name.endsWith("/") ? name : name + "/");
        tar.putArchiveEntry(entry);
        tar.closeArchiveEntry();
    }

    /** Adds one regular file as entry "./" + root.relativize(file), sized when this is called. */
    void addFile(Path root, Path file) throws IOException {
        addFile(root, file, Files.size(file));
    }

    /** Adds the first {@code length} bytes of file as entry "./" + root.relativize(file). */
    void addFile(Path root, Path file, long length) throws IOException {
        startFile(root, file, length);
        long remaining = length;
        try (InputStream in = Files.newInputStream(file)) {
            while (remaining > 0) {
                int read = in.readNBytes(buffer, 0, (int) Math.min(buffer.length, remaining));
                if (read == 0) {
                    throw new IOException("File shrank while archiving: " + file);
                }
                tar.write(buffer, 0, read);
                remaining -= read;
            }
        }
        endFile(length);
    }

    /** Opens the entry "./" + root.relativize(file) of the given size; content follows via write(). */
    void startFile(Path root, Path file, long length) throws IOException {
        if (length < 0) {
            throw new IllegalArgumentException("Negative length " + length + " for " + file);
        }
        long size = Files.size(file);
        if (size < length) {
            throw new IOException("File " + file + " is " + size + " bytes, shorter than the " + length
                    + " bytes requested");
        }
        TarArchiveEntry entry = new TarArchiveEntry(entryName(root, file));
        entry.setSize(length);
        entry.setModTime(Files.getLastModifiedTime(file).toMillis());
        tar.putArchiveEntry(entry);
    }

    /** Content bytes for the file entry opened by startFile. */
    void write(byte[] b, int off, int len) throws IOException {
        tar.write(b, off, len);
    }

    /** Closes the file entry opened by startFile; written is the number of content bytes handed to write(). */
    void endFile(long written) throws IOException {
        tar.closeArchiveEntry();
        filesWritten++;
        bytesWritten += written;
    }

    long filesWritten() {
        return filesWritten;
    }

    long bytesWritten() {
        return bytesWritten;
    }

    /** Writes the tar trailer. Idempotent. */
    void finish() throws IOException {
        if (!finished) {
            finished = true;
            tar.finish();
        }
    }

    /** Finishes the tar; the caller-owned underlying stream is left open. */
    void close() throws IOException {
        finish();
    }

    private static String entryName(Path root, Path path) {
        return "./" + root.relativize(path);
    }
}
