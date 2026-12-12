plugins {
    application
    id("com.gradleup.shadow") version "9.6.1"
    java
}

group = "isel.cron"
version = "1.0"

val mainClassName = "cron.worker.Worker"
val dockerJavaVersion = "3.7.1"

repositories {
    mavenCentral()
}

dependencies {
    // resolvido pelo includeBuild do settings.gradle.kts; o worker não usa gRPC
    implementation("isel.cron:cronCommon:1.0")

    // lançamento dos contentores tp2-tasks (mesma biblioteca e versão do TP1)
    implementation("com.github.docker-java:docker-java-core:$dockerJavaVersion")
    implementation("com.github.docker-java:docker-java-transport-httpclient5:$dockerJavaVersion")

    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.encoding = "UTF-8"
}

application {
    mainClass = mainClassName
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
