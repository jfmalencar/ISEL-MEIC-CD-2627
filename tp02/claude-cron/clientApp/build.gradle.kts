plugins {
    application
    id("com.gradleup.shadow") version "9.6.1"
    java
}

group = "isel.cron"
version = "1.0"

val mainClassName = "cron.client.Client"

repositories {
    mavenCentral()
}

dependencies {
    // resolvido pelo includeBuild do settings.gradle.kts
    implementation("isel.cron:grpcContract:1.0")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.encoding = "UTF-8"
}

application {
    mainClass = mainClassName
}

// "gradle run": o menu lê do teclado
tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}

tasks.shadowJar {
    archiveClassifier = "jar-with-dependencies"
    manifest {
        attributes["Main-Class"] = mainClassName
    }
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    mergeServiceFiles()
    filesMatching("META-INF/services/**") {
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
    }
}
