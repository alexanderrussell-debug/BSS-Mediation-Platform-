package com.meridiantel.bss.ums.svc.enrichment;

import com.meridiantel.bss.ums.archrules.UmsServiceRules;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.junit.ArchTests;

@AnalyzeClasses(packages = "com.meridiantel.bss.ums", importOptions = ImportOption.DoNotIncludeTests.class)
public class ArchitectureTest {

    @ArchTest
    static final ArchTests ums = ArchTests.in(UmsServiceRules.class);
}
