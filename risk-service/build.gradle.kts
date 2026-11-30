plugins {
    application
}

dependencies {
    // Spring Boot used as a library through its BOM (no Boot Gradle plugin needed).
    implementation(platform("org.springframework.boot:spring-boot-dependencies:3.5.16"))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation(project(":protocol"))
    implementation("org.apache.kafka:kafka-clients:4.2.1")
    runtimeOnly("org.postgresql:postgresql")
}

application {
    mainClass.set("exsim.risksvc.RiskServiceApplication")
}
