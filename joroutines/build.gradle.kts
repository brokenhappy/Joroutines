plugins {
    // Apply the shared build logic from a convention plugin.
    // The shared code is located in `buildSrc/src/main/kotlin/kotlin-jvm.gradle.kts`.
    id("buildsrc.convention.kotlin-jvm")

    // Apply the Application plugin to add support for building an executable JVM application.
    application
}

val coroutinesComparisonTest by sourceSets.creating {
    java.srcDir("src/coroutinesComparisonTest/kotlin")
    resources.srcDir("src/coroutinesComparisonTest/resources")
    compileClasspath += sourceSets["main"].output + sourceSets["test"].output + configurations["testRuntimeClasspath"]
    runtimeClasspath += output + compileClasspath
}

kotlin.sourceSets["coroutinesComparisonTest"].kotlin.srcDir("src/coroutinesComparisonTest/kotlin")

dependencies {
    // Project "app" depends on project "utils". (Project paths are separated with ":", so ":utils" refers to the top-level "utils" project.)
    implementation(project(":utils"))
    testImplementation(kotlin("test"))

    val coroutinesComparisonTestImplementation by configurations.getting
    coroutinesComparisonTestImplementation(kotlin("test"))
    coroutinesComparisonTestImplementation(libs.kotlinxCoroutines)
}

application {
    // Define the Fully Qualified Name for the application main class
    // (Note that Kotlin compiles `App.kt` to a class with FQN `com.example.app.AppKt`.)
    mainClass = "com.woutwerkman.calltreevisualizer.app.AppKt"
}

tasks.register<Test>("coroutinesComparisonTest") {
    description = "Runs the coroutine comparison tests."
    group = "verification"
    testClassesDirs = coroutinesComparisonTest.output.classesDirs
    classpath = coroutinesComparisonTest.runtimeClasspath
}

tasks.named("check") {
    dependsOn("coroutinesComparisonTest")
}
