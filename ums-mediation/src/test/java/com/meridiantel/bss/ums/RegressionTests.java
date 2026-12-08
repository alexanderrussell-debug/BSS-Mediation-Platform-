package com.meridiantel.bss.ums;

/**
 * JUnit category for regression tests that encode the DESIRED behaviour for known defects
 * (UMS-301, UMS-433, RA-2024-031, RA-2025-007). They fail on the current code by design.
 * Excluded from the default build; run with {@code mvn test -Pregression-tests}.
 */
public interface RegressionTests {
}
