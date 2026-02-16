plugins {
    kotlin("jvm")
}

group = "com.woutwerkman.calltreevisualizer"
version = "unspecified"

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(kotlin("test"))
    testImplementation(libs.jetbrains.lincheck)
}

kotlin {
    jvmToolchain(24)
}

tasks.test {
    useJUnitPlatform()
}


tasks.test {
    useJUnitPlatform()
    jvmArgs("-XX:+EnableDynamicAgentLoading") // Otherwise Lincheck raises bunch of warnings
}

java {
    toolchain {
        // This forces the Test task (and compile task) to use an actual Java 24 JVM
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

tasks.withType<JavaCompile> {
    sourceCompatibility = "21"
    targetCompatibility = "21"
}
