package com.meridiantel.bss.ums.archrules;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.library.GeneralCodingRules;

/**
 * Architecture rules for UMS services extracted from the ums-mediation monolith. Services live in
 * {@code com.meridiantel.bss.ums.svc.<service>}; Kafka adapters of a service in
 * {@code ...svc.<service>.kafka}. Shared code is the framework-free kernel ({@code core},
 * {@code util}, {@code decode}, ... in ums-core) and the Kafka contracts ({@code contract},
 * generated {@code avro}) in ums-contracts.
 * <p>
 * Use from a service's tests:
 * <pre>
 * &#64;AnalyzeClasses(packages = "com.meridiantel.bss.ums", importOptions = ImportOption.DoNotIncludeTests.class)
 * class ArchitectureTest {
 *     &#64;ArchTest static final ArchTests ums = ArchTests.in(UmsServiceRules.class);
 * }
 * </pre>
 */
public final class UmsServiceRules {

    static final String SERVICES = "com.meridiantel.bss.ums.svc..";
    static final String CONTRACTS = "com.meridiantel.bss.ums.contract..";
    static final String AVRO = "com.meridiantel.bss.ums.avro..";

    private UmsServiceRules() {
    }

    /** Services talk to each other through Kafka contracts only, never through each other's classes. */
    @ArchTest
    static final ArchRule services_do_not_depend_on_each_other =
            slices().matching("com.meridiantel.bss.ums.svc.(*)..").namingSlices("service $1")
                    .should().notDependOnEachOther()
                    .allowEmptyShould(true);

    /** No package cycles inside a service. */
    @ArchTest
    static final ArchRule services_are_free_of_cycles =
            slices().matching("com.meridiantel.bss.ums.svc.(*).(**)").namingSlices("$1.$2")
                    .should().beFreeOfCycles()
                    .allowEmptyShould(true);

    /**
     * Monolith orchestration and wiring is not a dependency: a service owns its own pipeline and
     * Spring configuration. (ums-mediation is not on a service's classpath anyway; this makes a
     * class copied over from it fail the build.)
     */
    @ArchTest
    static final ArchRule services_do_not_use_monolith_orchestration =
            noClasses().that().resideInAPackage(SERVICES)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            "com.meridiantel.bss.ums.engine..", "com.meridiantel.bss.ums.config..",
                            "com.meridiantel.bss.ums.tools..")
                    .orShould().dependOnClassesThat().haveFullyQualifiedName("com.meridiantel.bss.ums.Main")
                    .allowEmptyShould(true);

    /** The shared kernel and the contracts stay framework-free, so every service can use them. */
    @ArchTest
    static final ArchRule shared_code_is_framework_free =
            noClasses().that().resideInAnyPackage("com.meridiantel.bss.ums..")
                    .and().resideOutsideOfPackage(SERVICES)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            "org.springframework..", "org.apache.kafka..", "jakarta..")
                    .allowEmptyShould(true);

    /** Shared code never depends on a service. */
    @ArchTest
    static final ArchRule shared_code_does_not_depend_on_services =
            noClasses().that().resideInAnyPackage("com.meridiantel.bss.ums..")
                    .and().resideOutsideOfPackage(SERVICES)
                    .should().dependOnClassesThat().resideInAPackage(SERVICES)
                    .allowEmptyShould(true);

    /** Kafka client code only in a service's kafka adapter package. */
    @ArchTest
    static final ArchRule kafka_only_in_kafka_adapters =
            noClasses().that().resideInAPackage(SERVICES)
                    .and().resideOutsideOfPackage("com.meridiantel.bss.ums.svc.*.kafka..")
                    .should().dependOnClassesThat().resideInAnyPackage("org.apache.kafka..", "org.springframework.kafka..")
                    .allowEmptyShould(true);

    /**
     * Wire format is the versioned Avro contract (ums-contracts): only kafka adapters touch the
     * generated Avro classes and the codec; the rest of a service works on UsageRecord.
     */
    @ArchTest
    static final ArchRule avro_only_in_kafka_adapters =
            noClasses().that().resideInAPackage(SERVICES)
                    .and().resideOutsideOfPackage("com.meridiantel.bss.ums.svc.*.kafka..")
                    .should().dependOnClassesThat().resideInAnyPackage(AVRO, "org.apache.avro..")
                    .orShould().dependOnClassesThat().haveFullyQualifiedName("com.meridiantel.bss.ums.contract.UmsWireCodec")
                    .allowEmptyShould(true);

    /** UMS-412: no Java serialization on the wire or in state. */
    @ArchTest
    static final ArchRule no_java_serialization =
            noClasses().that().resideInAnyPackage(SERVICES, CONTRACTS)
                    .should().dependOnClassesThat().haveFullyQualifiedName("java.io.ObjectOutputStream")
                    .orShould().dependOnClassesThat().haveFullyQualifiedName("java.io.ObjectInputStream")
                    .allowEmptyShould(true);

    /** SLF4J only (no Log4j 1.x, java.util.logging, commons-logging, System.out). */
    @ArchTest
    static final ArchRule slf4j_only =
            noClasses().that().resideInAPackage("com.meridiantel.bss.ums..")
                    .should().dependOnClassesThat().resideInAnyPackage("org.apache.log4j..", "org.apache.commons.logging..")
                    .allowEmptyShould(true);

    @ArchTest
    static final ArchRule no_java_util_logging = GeneralCodingRules.NO_CLASSES_SHOULD_USE_JAVA_UTIL_LOGGING;

    @ArchTest
    static final ArchRule services_do_not_write_to_stdout =
            noClasses().that().resideInAPackage(SERVICES)
                    .should(GeneralCodingRules.ACCESS_STANDARD_STREAMS)
                    .allowEmptyShould(true);

    /** Constructor injection only. */
    @ArchTest
    static final ArchRule no_field_injection = GeneralCodingRules.NO_CLASSES_SHOULD_USE_FIELD_INJECTION;
}
