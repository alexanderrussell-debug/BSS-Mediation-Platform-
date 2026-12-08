package com.meridiantel.bss.ums;

import java.io.File;
import java.nio.file.Files;

/** Scratch-directory helpers for tests. */
public final class TestDirs {

    private TestDirs() {
    }

    public static void delete(File f) {
        if (f == null) return;
        File[] children = Files.isSymbolicLink(f.toPath()) ? null : f.listFiles();
        if (children != null) {
            for (int i = 0; i < children.length; i++) {
                delete(children[i]);
            }
        }
        f.delete();
    }
}
