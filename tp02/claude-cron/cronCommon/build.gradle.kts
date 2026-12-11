plugins {
    `java-library`
}

// Coordenadas usadas pelo agendador e pelo worker: isel.cron:cronCommon:1.0
group = "isel.cron"
version = "1.0"

repositories {
    mavenCentral()
}

dependencies {
    // "api": quem depende do cronCommon recebe também o cliente RabbitMQ e o Gson
    api("com.rabbitmq:amqp-client:5.37.0")
    api("com.google.code.gson:gson:2.11.0")
}

tasks.withType<JavaCompile>().configureEach {
    options.release = 21
    options.encoding = "UTF-8"
}
