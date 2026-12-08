package com.meridiantel.bss.ums.collect;

public class CollectorFactory {

    public FileCollector getCollector(String type) {
        if ("SFTP".equalsIgnoreCase(type)) {
            return new SftpCollector();
        }
        if ("FTP".equalsIgnoreCase(type)) {
            throw new IllegalArgumentException("collector=FTP is no longer supported (plaintext credentials,"
                    + " SEC-2023-118): set collector=SFTP and stream.<NAME>.sftp.*");
        }
        return new LocalDirCollector();
    }
}
