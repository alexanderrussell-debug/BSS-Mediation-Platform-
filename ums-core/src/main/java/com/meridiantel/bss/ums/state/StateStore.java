package com.meridiantel.bss.ums.state;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;
import java.util.zip.CheckedOutputStream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Versioned state file (UMS-412), replacing Java serialization of dedup.ser / pending.ser.
 * <pre>
 *   "UMSSTATE"    8 bytes ASCII magic
 *   version       1 byte  (format version of the payload, see {@link #VERSION})
 *   kind          string  (e.g. "DEDUP", "PENDING") - a file is never read as the wrong state
 *   payload       written / read by the {@link Codec}
 *   crc32         8 bytes, CRC32 of everything before it
 * </pre>
 * Strings are an int byte length (-1 = null) followed by UTF-8 bytes. Writes go to NAME.tmp and are
 * atomically renamed over the old file.
 * <p>
 * A file that starts with the Java serialization stream magic (0xACED, UMS 5.2 and earlier) is
 * read once with {@link ObjectInputStream} (restricted to the classes the old state used),
 * converted by {@link Codec#fromLegacy}, kept as NAME.legacy and rewritten in this format.
 * A file that cannot be read fails loudly instead of starting empty: losing pending.ser means
 * unbilled sessions.
 */
public class StateStore<T> {

    private static final Logger log = LoggerFactory.getLogger(StateStore.class);

    static final byte[] MAGIC = "UMSSTATE".getBytes(StandardCharsets.US_ASCII);
    /** Current payload format version. Bump it (and read the old one) for incompatible changes. */
    public static final int VERSION = 1;

    private static final int JAVA_SERIAL_MAGIC = 0xACED;

    private static final ObjectInputFilter LEGACY_FILTER = ObjectInputFilter.Config.createFilter(
            "maxdepth=20;maxarray=10000000;java.util.HashSet;java.util.Map$Entry;java.lang.Object;java.util.HashMap;java.util.ArrayList;java.util.LinkedList;"
            + "java.util.Hashtable;java.util.Date;java.lang.String;java.lang.Number;java.lang.Integer;"
            + "java.lang.Long;java.lang.Boolean;com.meridiantel.bss.ums.core.UsageRecord;!*");

    /** Converts one kind of state to and from the payload. */
    public interface Codec<T> {
        String kind();

        void write(DataOutputStream out, T value) throws IOException;

        T read(DataInputStream in, int version) throws IOException;

        /** The object graph found in a legacy Java-serialized file. */
        T fromLegacy(Object legacy) throws IOException;
    }

    private final File file;
    private final Codec<T> codec;

    public StateStore(String file, Codec<T> codec) {
        this.file = new File(file);
        this.codec = codec;
    }

    /** @return the stored state, or null if there is no state file yet */
    public T load() throws IOException {
        if (!file.exists()) {
            return null;
        }
        if (isLegacy(file)) {
            return migrateLegacy();
        }
        try (InputStream raw = new BufferedInputStream(new FileInputStream(file))) {
            CheckedInputStream checked = new CheckedInputStream(raw, new CRC32());
            DataInputStream in = new DataInputStream(checked);
            byte[] magic = new byte[MAGIC.length];
            in.readFully(magic);
            if (!Arrays.equals(magic, MAGIC)) {
                throw new IOException(file + " is not a UMS state file");
            }
            int version = in.readUnsignedByte();
            if (version < 1 || version > VERSION) {
                throw new IOException(file + " has state format version " + version + ", this UMS reads up to "
                        + VERSION + " (written by a newer UMS?)");
            }
            String kind = readString(in);
            if (!codec.kind().equals(kind)) {
                throw new IOException(file + " holds " + kind + " state, expected " + codec.kind());
            }
            T value = codec.read(in, version);
            long expected = checked.getChecksum().getValue();
            if (in.readLong() != expected) {
                throw new IOException(file + ": checksum mismatch (truncated or corrupt)");
            }
            if (in.read() != -1) {
                throw new IOException(file + ": unexpected data after checksum");
            }
            return value;
        } catch (EOFException e) {
            throw new IOException(file + ": truncated state file", e);
        }
    }

    public void save(T value) throws IOException {
        File dir = file.getAbsoluteFile().getParentFile();
        dir.mkdirs();
        File tmp = new File(dir, file.getName() + ".tmp");
        try (FileOutputStream fos = new FileOutputStream(tmp)) {
            CheckedOutputStream checked = new CheckedOutputStream(new BufferedOutputStream(fos), new CRC32());
            DataOutputStream out = new DataOutputStream(checked);
            out.write(MAGIC);
            out.writeByte(VERSION);
            writeString(out, codec.kind());
            codec.write(out, value);
            out.flush();
            out.writeLong(checked.getChecksum().getValue());
            out.flush();
            fos.getFD().sync();
        }
        Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private T migrateLegacy() throws IOException {
        Object legacy;
        try (ObjectInputStream in = new ObjectInputStream(new BufferedInputStream(new FileInputStream(file)))) {
            in.setObjectInputFilter(LEGACY_FILTER);
            legacy = in.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException(file + ": unreadable legacy state", e);
        }
        T value = codec.fromLegacy(legacy);
        File backup = new File(file.getPath() + ".legacy");
        if (!backup.exists()) {
            Files.copy(file.toPath(), backup.toPath());
        }
        save(value);
        log.info("Migrated legacy Java-serialized " + file + " to UMSSTATE v" + VERSION + " (original kept as "
                + backup.getName() + ")");
        return value;
    }

    static boolean isLegacy(File f) throws IOException {
        try (DataInputStream in = new DataInputStream(new FileInputStream(f))) {
            return in.readUnsignedShort() == JAVA_SERIAL_MAGIC;
        } catch (EOFException e) {
            return false;
        }
    }

    public static void writeString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeInt(-1);
            return;
        }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    public static String readString(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n == -1) {
            return null;
        }
        if (n < 0) {
            throw new IOException("bad string length " + n);
        }
        byte[] b = new byte[n];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    public File getFile() {
        return file;
    }
}
