plugins {
    application
    id("com.gradleup.shadow") version "9.6.1"
    java
}

group = "isel.cron"
version = "1.0"

val mainClassName = "cron.scheduler.SchedulerServer"

repositories {
    mavenCentral()
}

dependencies {
    // resolvidos pelos includeBuild do settings.gradle.kts (pastas lado a lado)
    implementation("isel.cron:grpcContract:1.0")
    implementation("isel.cron:cronCommon:1.0")

    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.encoding = "UTF-8"
}

application {
    mainClass = mainClassName
}

// "gradle run --args='--name s1'"
tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}

tasks.shadowJar {
    archiveClassifier = "jar-with-dependencies"
    manifest {
        attributes["Main-Class"] = mainClassName
    }
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    mergeServiceFiles()   // necessário para o gRPC encontrar os providers (META-INF/services)
    filesMatching("META-INF/services/**") {
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
    }
}
