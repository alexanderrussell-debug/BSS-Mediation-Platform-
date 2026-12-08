package com.meridiantel.bss.ums.contract;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Properties;

import com.meridiantel.bss.ums.core.StreamConfig;

/**
 * Collector -&gt; decoder-svc file hand-off over a shared directory (the "inbox"):
 * <pre>
 *   &lt;inbox&gt;/&lt;handoffId&gt;/handoff.properties   version, stream, type, timezone, country, file
 *   &lt;inbox&gt;/&lt;handoffId&gt;/&lt;file&gt;                the raw network file, unchanged
 * </pre>
 * The directory is assembled as {@code <inbox>/.<handoffId>.tmp} and renamed into place, so the
 * decoder only ever sees complete hand-offs. Names starting with '.' are never picked up. The
 * decoder deletes the directory once the file's events are committed to Kafka.
 */
public final class DecoderHandoff {

    public static final String DESCRIPTOR = "handoff.properties";
    public static final int VERSION = 1;

    private final String handoffId;
    private final File dir;
    private final StreamConfig stream;
    private final File file;

    private DecoderHandoff(String handoffId, File dir, StreamConfig stream, File file) {
        this.handoffId = handoffId;
        this.dir = dir;
        this.stream = stream;
        this.file = file;
    }

    public String handoffId() { return handoffId; }
    public File dir() { return dir; }
    /** name, type, timezone and country - all a decoder reads from the stream config. */
    public StreamConfig stream() { return stream; }
    public File file() { return file; }

    /** Copies {@code file} into a new hand-off of {@code cfg} under {@code inbox}. */
    public static DecoderHandoff write(File inbox, String handoffId, StreamConfig cfg, File file) throws IOException {
        if (handoffId.startsWith(".") || handoffId.contains("/") || handoffId.contains(File.separator)) {
            throw new IllegalArgumentException("invalid handoff id " + handoffId);
        }
        File tmp = new File(inbox, "." + handoffId + ".tmp");
        if (!tmp.mkdirs()) {
            throw new IOException("cannot create " + tmp);
        }
        Files.copy(file.toPath(), new File(tmp, file.getName()).toPath(), StandardCopyOption.COPY_ATTRIBUTES);
        Properties p = new Properties();
        p.setProperty("version", String.valueOf(VERSION));
        p.setProperty("stream", cfg.getName());
        p.setProperty("type", cfg.getType());
        p.setProperty("file", file.getName());
        if (cfg.getTimezone() != null) p.setProperty("timezone", cfg.getTimezone());
        if (cfg.getCountry() != null) p.setProperty("country", cfg.getCountry());
        try (OutputStream out = new FileOutputStream(new File(tmp, DESCRIPTOR))) {
            p.store(out, "UMS decoder hand-off");
        }
        File dir = new File(inbox, handoffId);
        Files.move(tmp.toPath(), dir.toPath(), StandardCopyOption.ATOMIC_MOVE);
        return new DecoderHandoff(handoffId, dir, cfg, new File(dir, file.getName()));
    }

    /** Reads a complete hand-off directory. */
    public static DecoderHandoff read(File dir) throws IOException {
        Properties p = new Properties();
        try (InputStream in = new FileInputStream(new File(dir, DESCRIPTOR))) {
            p.load(in);
        }
        int version = Integer.parseInt(p.getProperty("version", "0"));
        if (version != VERSION) {
            throw new IOException(dir + ": unsupported hand-off version " + version);
        }
        StreamConfig cfg = new StreamConfig();
        cfg.setName(require(p, "stream", dir));
        cfg.setType(require(p, "type", dir));
        cfg.setTimezone(p.getProperty("timezone"));
        cfg.setCountry(p.getProperty("country"));
        String name = require(p, "file", dir);
        if (name.contains("/") || name.contains(File.separator) || name.startsWith(".")) {
            throw new IOException(dir + ": invalid file name " + name);
        }
        return new DecoderHandoff(dir.getName(), dir, cfg, new File(dir, name));
    }

    /** Hand-off directories ready to decode, oldest first. */
    public static File[] pending(File inbox) {
        File[] dirs = inbox.listFiles(f -> f.isDirectory() && !f.getName().startsWith("."));
        if (dirs == null) {
            return new File[0];
        }
        java.util.Arrays.sort(dirs, java.util.Comparator.comparingLong(File::lastModified).thenComparing(File::getName));
        return dirs;
    }

    /** Removes a hand-off directory (and a leftover temporary one). */
    public static void delete(File dir) {
        File[] children = dir.listFiles();
        if (children != null) {
            for (File c : children) {
                c.delete();
            }
        }
        dir.delete();
    }

    private static String require(Properties p, String key, File dir) throws IOException {
        String v = p.getProperty(key);
        if (v == null || v.isEmpty()) {
            throw new IOException(dir + ": " + DESCRIPTOR + " has no " + key);
        }
        return v;
    }
}
