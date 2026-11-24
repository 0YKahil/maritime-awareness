plugins {
    java
    alias(libs.plugins.shadow)
}

group = "dev.maritime"
version = "1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

repositories {
    mavenCentral()
}

val localRuntime by configurations.creating {
    extendsFrom(configurations.implementation.get(), configurations.runtimeOnly.get())
}

dependencies {
    implementation(project(":common"))
    implementation(libs.flink.connector.kafka)

    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.clients)
    compileOnly(libs.flink.connector.base)

    localRuntime(libs.flink.streaming.java)
    localRuntime(libs.flink.clients)
    localRuntime(libs.flink.connector.base)
    localRuntime(libs.log4j.slf4j2.impl)
    localRuntime(libs.log4j.core)

    testImplementation(libs.flink.streaming.java)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.connector.base)
    testImplementation(libs.flink.test.utils)
    testImplementation(variantOf(libs.flink.streaming.java) { classifier("tests") })
    testImplementation(variantOf(libs.flink.runtime) { classifier("tests") })
    testImplementation(platform("org.junit:junit-bom:6.0.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.shadowJar {
    archiveClassifier = "all"
    mergeServiceFiles()
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA")
}

tasks.register<JavaExec>("runCleaning") {
    group = "application"
    description = "Runs the cleaning job in a local Flink mini cluster."
    mainClass = "dev.maritime.flink.clean.CleaningJob"
    classpath = sourceSets.main.get().output + localRuntime + files("src/local/resources")
    workingDir = rootDir
}

tasks.test {
    useJUnitPlatform()
}
