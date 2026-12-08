package com.meridiantel.bss.ums.core;

/**
 * One input stream (one network source). Loaded from ums.properties: stream.&lt;NAME&gt;.*
 */
public class StreamConfig {

    private String name;
    private String type;
    private String collector;   // LOCAL or SFTP
    private String inputDir;
    private String filePattern;
    private String timezone;
    private String country;
    private String sftpHost;
    private int sftpPort = 22;
    private String sftpUser;
    private String sftpPassword;
    private String sftpPasswordFile;
    private String sftpPrivateKey;
    private String sftpKnownHosts;
    private boolean sftpStrictHostKeyChecking = true;
    private String sftpRemoteDir;

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    public String getCollector() { return collector; }
    public void setCollector(String collector) { this.collector = collector; }
    public String getInputDir() { return inputDir; }
    public void setInputDir(String inputDir) { this.inputDir = inputDir; }
    public String getFilePattern() { return filePattern; }
    public void setFilePattern(String filePattern) { this.filePattern = filePattern; }
    public String getTimezone() { return timezone; }
    public void setTimezone(String timezone) { this.timezone = timezone; }
    public String getCountry() { return country; }
    public void setCountry(String country) { this.country = country; }
    public String getSftpHost() { return sftpHost; }
    public void setSftpHost(String sftpHost) { this.sftpHost = sftpHost; }
    public int getSftpPort() { return sftpPort; }
    public void setSftpPort(int sftpPort) { this.sftpPort = sftpPort; }
    public String getSftpUser() { return sftpUser; }
    public void setSftpUser(String sftpUser) { this.sftpUser = sftpUser; }
    public String getSftpPassword() { return sftpPassword; }
    public void setSftpPassword(String sftpPassword) { this.sftpPassword = sftpPassword; }
    public String getSftpPasswordFile() { return sftpPasswordFile; }
    public void setSftpPasswordFile(String sftpPasswordFile) { this.sftpPasswordFile = sftpPasswordFile; }
    public String getSftpPrivateKey() { return sftpPrivateKey; }
    public void setSftpPrivateKey(String sftpPrivateKey) { this.sftpPrivateKey = sftpPrivateKey; }
    public String getSftpKnownHosts() { return sftpKnownHosts; }
    public void setSftpKnownHosts(String sftpKnownHosts) { this.sftpKnownHosts = sftpKnownHosts; }
    public boolean isSftpStrictHostKeyChecking() { return sftpStrictHostKeyChecking; }
    public void setSftpStrictHostKeyChecking(boolean b) { this.sftpStrictHostKeyChecking = b; }
    public String getSftpRemoteDir() { return sftpRemoteDir; }
    public void setSftpRemoteDir(String sftpRemoteDir) { this.sftpRemoteDir = sftpRemoteDir; }

    public String toString() {
        return "Stream[" + name + " " + type + " " + collector + " " + inputDir + " tz=" + timezone + "]";
    }
}
