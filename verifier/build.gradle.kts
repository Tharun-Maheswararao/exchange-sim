plugins {
    application
}

dependencies {
    implementation(project(":protocol"))
    implementation(project(":golden"))
    implementation("org.apache.kafka:kafka-clients:4.2.1")
    implementation("org.slf4j:slf4j-api:2.0.16")
    runtimeOnly("org.postgresql:postgresql:42.7.4")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")
}

application {
    mainClass.set("exsim.verifier.Verifier")
    applicationDefaultJvmArgs = listOf("-Xmx2g")
}
