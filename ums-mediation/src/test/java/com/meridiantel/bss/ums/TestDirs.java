package com.meridiantel.bss.ums;

import java.io.File;

/** Scratch-directory helpers for tests. */
public final class TestDirs {

    private TestDirs() {
    }

    public static void delete(File f) {
        if (f == null || !f.exists()) return;
        File[] children = f.listFiles();
        if (children != null) {
            for (int i = 0; i < children.length; i++) {
                delete(children[i]);
            }
        }
        f.delete();
    }
}
