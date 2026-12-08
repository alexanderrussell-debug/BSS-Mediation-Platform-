package com.meridiantel.bss.ums.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.StringTokenizer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.env.PropertyResolver;
import org.springframework.core.env.PropertySourcesPropertyResolver;

/**
 * Reads stream definitions:
 * <pre>
 *   ums.streams=MSC_SG,PGW_SG
 *   stream.MSC_SG.type=MSC_BER
 *   stream.MSC_SG.collector=LOCAL
 *   ...
 * </pre>
 * In the application the keys come from the Spring {@code Environment}, so environment variables
 * and system properties override ums.properties (e.g. {@code STREAM_MSC_ID_COLLECTOR=SFTP}).
 */
public class StreamConfigLoader {

    private static final Logger log = LoggerFactory.getLogger(StreamConfigLoader.class);

    private PropertyResolver properties;
    private String dataDir;

    public List load() {
        List result = new ArrayList();
        String names = properties.getProperty("ums.streams", "");
        StringTokenizer st = new StringTokenizer(names, ",");
        while (st.hasMoreTokens()) {
            String n = st.nextToken().trim();
            String p = "stream." + n + ".";
            StreamConfig c = new StreamConfig();
            c.setName(n);
            c.setType(properties.getProperty(p + "type"));
            c.setCollector(properties.getProperty(p + "collector", "LOCAL"));
            c.setInputDir(properties.getProperty(p + "inputDir", dataDir + "/input/" + n));
            c.setFilePattern(properties.getProperty(p + "filePattern", ".*"));
            c.setTimezone(properties.getProperty(p + "timezone", "Asia/Singapore"));
            c.setCountry(properties.getProperty(p + "country", "SG"));
            c.setSftpHost(blankToNull(properties.getProperty(p + "sftp.host")));
            c.setSftpPort(Integer.parseInt(properties.getProperty(p + "sftp.port", "22").trim()));
            c.setSftpUser(blankToNull(properties.getProperty(p + "sftp.user")));
            c.setSftpPassword(blankToNull(properties.getProperty(p + "sftp.password")));
            c.setSftpPasswordFile(blankToNull(properties.getProperty(p + "sftp.passwordFile")));
            c.setSftpPrivateKey(blankToNull(properties.getProperty(p + "sftp.privateKey")));
            c.setSftpKnownHosts(blankToNull(properties.getProperty(p + "sftp.knownHosts")));
            c.setSftpStrictHostKeyChecking(!"no".equalsIgnoreCase(properties.getProperty(p + "sftp.strictHostKeyChecking", "yes").trim()));
            c.setSftpRemoteDir(blankToNull(properties.getProperty(p + "sftp.remoteDir")));
            log.info("Configured " + c);
            result.add(c);
        }
        return result;
    }

    private static String blankToNull(String s) {
        return s == null || s.trim().length() == 0 ? null : s.trim();
    }

    public void setPropertyResolver(PropertyResolver properties) { this.properties = properties; }

    /** Plain properties (tests / tools); ${...} placeholders are resolved within the same set. */
    public void setProperties(Properties properties) {
        MutablePropertySources sources = new MutablePropertySources();
        sources.addFirst(new PropertiesPropertySource("streams", properties));
        this.properties = new PropertySourcesPropertyResolver(sources);
    }

    public void setDataDir(String dataDir) { this.dataDir = dataDir; }
}
