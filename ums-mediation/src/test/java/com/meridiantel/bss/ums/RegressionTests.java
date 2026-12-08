package com.meridiantel.bss.ums;

/**
 * JUnit 5 tag for regression tests that encode the DESIRED behaviour for known defects
 * (UMS-301, UMS-433, RA-2024-031, RA-2025-007). They run in the default build; run them alone
 * with {@code mvn test -Pregression-tests}.
 */
public final class RegressionTests {

    public static final String TAG = "regression";

    private RegressionTests() {
    }
}
