import org.jetbrains.kotlin.gradle.tasks.KotlinCompile

plugins {
    // Apply the shared build logic from a convention plugin.
    // The shared code is located in `buildSrc/src/main/kotlin/kotlin-jvm.gradle.kts`.
    id("buildsrc.convention.kotlin-jvm")

    // Apply the Application plugin to add support for building an executable JVM application.
    application
}

dependencies {
    // Project "app" depends on project "utils". (Project paths are separated with ":", so ":utils" refers to the top-level "utils" project.)
    implementation(project(":utils"))
    implementation(project(":joroutinesOnJdk21"))
    implementation(libs.jox.channels)
    testImplementation(kotlin("test"))
    testImplementation(libs.kotlinxCoroutines)
    testImplementation(libs.immutable.collections)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.jetbrains.lincheck)
}

application {
    // Define the Fully Qualified Name for the application main class
    // (Note that Kotlin compiles `App.kt` to a class with FQN `com.example.app.AppKt`.)
    mainClass = "com.woutwerkman.calltreevisualizer.app.AppKt"
}

val compileTestKotlin: KotlinCompile by tasks
compileTestKotlin.compilerOptions {
    freeCompilerArgs.set(listOf("-Xcontext-parameters"))
}