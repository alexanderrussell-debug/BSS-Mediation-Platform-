package com.meridiantel.bss.ums;

/**
 * JUnit 5 tag for regression tests that encode the DESIRED behaviour for known defects
 * (UMS-301, UMS-433, RA-2024-031, RA-2025-007). They run in the default build; run them alone
 * with {@code mvn test -Pregression-tests}. Tests also tagged {@link #KNOWN_DEFECT_TAG} cover
 * defects that are not fixed yet: the default build excludes them, the profile runs them.
 */
public final class RegressionTests {

    public static final String TAG = "regression";

    public static final String KNOWN_DEFECT_TAG = "known-defect";

    private RegressionTests() {
    }
}
