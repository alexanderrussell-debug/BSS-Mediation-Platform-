package com.meridiantel.bss.ums.collect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;

import org.apache.sshd.common.file.virtualfs.VirtualFileSystemFactory;
import org.apache.sshd.server.SshServer;
import org.apache.sshd.server.keyprovider.SimpleGeneratorHostKeyProvider;
import org.apache.sshd.sftp.server.SftpSubsystemFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.core.StreamConfig;

/** SftpCollector against an in-process Apache MINA SFTP server. */
public class SftpCollectorTest {

    private static final String USER = "cdrpull";
    private static final String PASSWORD = "test-only-password";

    private File root;
    private File remote;
    private File work;
    private SshServer sshd;

    @BeforeEach
    public void setUp() throws Exception {
        root = new File("target/sftp-test-" + System.nanoTime()).getAbsoluteFile();
        remote = new File(root, "sftp/export/cdr/out");
        remote.mkdirs();
        work = new File(root, "work");

        sshd = SshServer.setUpDefaultServer();
        sshd.setHost("127.0.0.1");
        sshd.setPort(0);
        sshd.setKeyPairProvider(new SimpleGeneratorHostKeyProvider(new File(root, "hostkey.ser").toPath()));
        sshd.setPasswordAuthenticator((u, p, s) -> USER.equals(u) && PASSWORD.equals(p));
        sshd.setSubsystemFactories(Collections.singletonList(new SftpSubsystemFactory()));
        sshd.setFileSystemFactory(new VirtualFileSystemFactory(new File(root, "sftp").toPath()));
        sshd.start();
    }

    @AfterEach
    public void tearDown() throws Exception {
        sshd.stop(true);
        TestDirs.delete(root);
    }

    private StreamConfig cfg() {
        StreamConfig c = new StreamConfig();
        c.setName("MSC_ID");
        c.setCollector("SFTP");
        c.setFilePattern("CDR_MSC.*\\.ber");
        c.setSftpHost("127.0.0.1");
        c.setSftpPort(sshd.getPort());
        c.setSftpUser(USER);
        c.setSftpPassword(PASSWORD);
        c.setSftpStrictHostKeyChecking(false);
        c.setSftpRemoteDir("/export/cdr/out");
        return c;
    }

    private void remoteFile(String name, String content) throws Exception {
        Files.write(new File(remote, name).toPath(), content.getBytes(StandardCharsets.ISO_8859_1));
    }

    @Test
    public void testDownloadsMatchingFilesAndDeletesThemRemotely() throws Exception {
        remoteFile("CDR_MSC_ID01_0002.ber", "two");
        remoteFile("CDR_MSC_ID01_0001.ber", "one");
        remoteFile("README.txt", "not a CDR");
        new File(remote, "CDR_MSC_DIR.ber").mkdir();

        List files = new CollectorFactory().getCollector("SFTP").collect(cfg(), work.getPath());

        assertEquals(2, files.size());
        assertEquals("CDR_MSC_ID01_0001.ber", ((File) files.get(0)).getName());
        assertEquals("one", new String(Files.readAllBytes(((File) files.get(0)).toPath()), StandardCharsets.ISO_8859_1));
        assertEquals("two", new String(Files.readAllBytes(((File) files.get(1)).toPath()), StandardCharsets.ISO_8859_1));
        assertFalse(new File(remote, "CDR_MSC_ID01_0001.ber").exists(), "collected file deleted on the switch");
        assertFalse(new File(remote, "CDR_MSC_ID01_0002.ber").exists());
        assertTrue(new File(remote, "README.txt").exists(), "non-matching file untouched");
        assertEquals(0, work.list((d, n) -> n.endsWith(".part")).length);
    }

    @Test
    public void testPasswordFromMountedSecretFile() throws Exception {
        remoteFile("CDR_MSC_ID01_0001.ber", "one");
        File secret = new File(root, "password");
        Files.write(secret.toPath(), (PASSWORD + "\n").getBytes(StandardCharsets.UTF_8));
        StreamConfig c = cfg();
        c.setSftpPassword(null);
        c.setSftpPasswordFile(secret.getPath());

        assertEquals(1, new SftpCollector().collect(c, work.getPath()).size());
    }

    @Test
    public void testWrongPasswordFails() {
        StreamConfig c = cfg();
        c.setSftpPassword("wrong");
        assertThrows(Exception.class, () -> new SftpCollector().collect(c, work.getPath()));
    }

    @Test
    public void testUnknownHostKeyIsRefusedByDefault() throws Exception {
        remoteFile("CDR_MSC_ID01_0001.ber", "one");
        StreamConfig c = cfg();
        c.setSftpStrictHostKeyChecking(true);
        c.setSftpKnownHosts(new File(root, "known_hosts").getPath());
        assertThrows(Exception.class, () -> new SftpCollector().collect(c, work.getPath()));
        assertTrue(new File(remote, "CDR_MSC_ID01_0001.ber").exists());
    }

    @Test
    public void testFtpCollectorWasRemoved() {
        assertThrows(IllegalArgumentException.class, () -> new CollectorFactory().getCollector("FTP"));
    }
}
