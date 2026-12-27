import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

plugins {
    kotlin("jvm") version "2.1.21"
    kotlin("plugin.allopen") version "2.1.21"
    id("me.champeau.jmh") version "0.7.3"
}

repositories {
    mavenCentral()
}

val jdk = providers.gradleProperty("javaVersion").get().toInt()

kotlin {
    jvmToolchain(jdk)
}

allOpen {
    annotation("org.openjdk.jmh.annotations.State")
}

dependencies {
    implementation("io.projectreactor:reactor-core:3.7.6")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor:1.10.2")
    implementation("io.projectreactor.netty:reactor-netty-http:1.2.6")
}

jmh {
    jmhVersion = "1.37"
    fork = 1
    warmupIterations = 2
    warmup = "2s"
    iterations = 3
    timeOnIteration = "3s"
    jvmArgs = listOf("-Xms2g", "-Xmx2g")
    profilers = listOf("gc")
    resultFormat = "JSON"
    resultsFile = layout.buildDirectory.file("results/jmh/results-jdk$jdk.json")
    humanOutputFile = layout.buildDirectory.file("results/jmh/human-jdk$jdk.txt")
    providers.gradleProperty("bench").orNull?.let { includes = listOf(it) }
}

tasks.register<JavaExec>("footprint") {
    group = "benchmark"
    description = "Heap retained by N parked tasks per concurrency model"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "bench.FootprintKt"
    javaLauncher = javaToolchains.launcherFor {
        languageVersion = JavaLanguageVersion.of(jdk)
    }
    jvmArgs = listOf("-Xms4g", "-Xmx4g")
    args = listOf(
        providers.gradleProperty("footprintTasks").getOrElse("1000000"),
        layout.buildDirectory
            .file("results/footprint/footprint-jdk$jdk.csv")
            .get().asFile.path,
    )
}

tasks.register<JavaExec>("realistic") {
    group = "benchmark"
    description = "Open-model load test: DB pool + 2 HTTP calls + rendering per request"
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "bench.realistic.RealisticKt"
    javaLauncher = javaToolchains.launcherFor {
        languageVersion = JavaLanguageVersion.of(jdk)
    }
    // `io` (default) or `cpu`; see bench.realistic.Workload.
    val workload = providers.gradleProperty("workload").getOrElse("io")
    args = listOfNotNull(
        "out=" + layout.buildDirectory
            // Timestamped, so that a new run never overwrites an earlier one.
            .file("results/realistic/realistic-$workload-jdk$jdk-" + LocalDateTime.now()
                .format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + ".csv")
            .get().asFile.path,
        "workload=$workload",
        // Without -Prps, each workload uses its own levels.
        providers.gradleProperty("rps").orNull?.let { "rps=$it" },
        "models=" + providers.gradleProperty("models")
            .getOrElse("virtualThreads,reactor,coroutines,coroutinesNetty"),
        "warmup=" + providers.gradleProperty("warmup").getOrElse("10"),
        "duration=" + providers.gradleProperty("duration").getOrElse("60"),
        "runnerJvmArgs=" + providers.gradleProperty("runnerJvmArgs").getOrElse(""),
        "drain=" + providers.gradleProperty("drain").getOrElse("30"),
        "maxTimeWait=" + providers.gradleProperty("maxTimeWait").getOrElse("1000"),
    )
}
