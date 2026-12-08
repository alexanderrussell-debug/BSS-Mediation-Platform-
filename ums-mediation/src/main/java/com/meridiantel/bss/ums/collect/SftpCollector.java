package com.meridiantel.bss.ums.collect;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Vector;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.JSch;
import com.jcraft.jsch.JSchException;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpException;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.util.FileUtil;

/**
 * Pulls CDR files from the network element's SFTP server and deletes them remotely.
 * Files are downloaded as NAME.part and renamed when complete; the remote file is only deleted
 * after a successful download, so a failed transfer is retried on the next cycle.
 */
public class SftpCollector implements FileCollector {

    private static final Logger log = LoggerFactory.getLogger(SftpCollector.class);

    private static final int TIMEOUT_MS = 30000;

    public List collect(StreamConfig cfg, String workDir) throws Exception {
        if (cfg.getSftpHost() == null || cfg.getSftpUser() == null || cfg.getSftpRemoteDir() == null) {
            throw new IllegalStateException(cfg.getName() + ": collector=SFTP needs stream." + cfg.getName()
                    + ".sftp.host, .user and .remoteDir");
        }
        List result = new ArrayList();
        FileUtil.ensureDir(workDir);
        Session session = connect(cfg);
        try {
            ChannelSftp sftp = (ChannelSftp) session.openChannel("sftp");
            sftp.connect(TIMEOUT_MS);
            try {
                List<String> names = new ArrayList<>();
                for (Object o : (Vector<?>) sftp.ls(cfg.getSftpRemoteDir())) {
                    ChannelSftp.LsEntry e = (ChannelSftp.LsEntry) o;
                    if (e.getAttrs().isReg() && e.getFilename().matches(cfg.getFilePattern())) {
                        names.add(e.getFilename());
                    }
                }
                Collections.sort(names);
                for (String name : names) {
                    File local = download(sftp, cfg, name, workDir);
                    if (local != null) {
                        result.add(local);
                    }
                }
            } finally {
                sftp.disconnect();
            }
        } finally {
            session.disconnect();
        }
        log.info(cfg.getName() + ": collected " + result.size() + " files via SFTP from " + cfg.getSftpHost());
        return result;
    }

    private File download(ChannelSftp sftp, StreamConfig cfg, String name, String workDir) {
        String remote = cfg.getSftpRemoteDir() + "/" + name;
        File part = new File(workDir, name + ".part");
        File local = new File(workDir, name);
        try {
            sftp.get(remote, part.getPath());
        } catch (SftpException e) {
            log.error("Download failed for " + name + " (" + e.getMessage() + ")");
            part.delete();
            return null;
        }
        if (!part.renameTo(local)) {
            log.error("Could not rename " + part + " to " + local);
            return null;
        }
        try {
            // delete on the switch so it doesn't fill up
            sftp.rm(remote);
        } catch (SftpException e) {
            log.warn("Could not delete remote " + remote + " (" + e.getMessage() + ") - it will be collected again");
        }
        return local;
    }

    private Session connect(StreamConfig cfg) throws JSchException, IOException {
        JSch jsch = new JSch();
        if (cfg.getSftpKnownHosts() != null && new File(cfg.getSftpKnownHosts()).exists()) {
            jsch.setKnownHosts(cfg.getSftpKnownHosts());
        }
        if (cfg.getSftpPrivateKey() != null) {
            jsch.addIdentity(cfg.getSftpPrivateKey());
        }
        Session s = jsch.getSession(cfg.getSftpUser(), cfg.getSftpHost(), cfg.getSftpPort());
        String password = password(cfg);
        if (password != null) {
            s.setPassword(password);
        }
        s.setConfig("StrictHostKeyChecking", cfg.isSftpStrictHostKeyChecking() ? "yes" : "no");
        s.setTimeout(TIMEOUT_MS);
        s.connect(TIMEOUT_MS);
        return s;
    }

    /** sftp.password, else the first line of sftp.passwordFile (mounted secret). */
    static String password(StreamConfig cfg) throws IOException {
        if (cfg.getSftpPassword() != null) {
            return cfg.getSftpPassword();
        }
        if (cfg.getSftpPasswordFile() != null) {
            List<String> lines = Files.readAllLines(new File(cfg.getSftpPasswordFile()).toPath(), StandardCharsets.UTF_8);
            return lines.isEmpty() ? "" : lines.get(0);
        }
        return null;
    }
}
