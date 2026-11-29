plugins {
    application
}

dependencies {
    implementation(project(":protocol"))
    implementation(project(":golden"))
    implementation("org.apache.kafka:kafka-clients:4.1.0")
    implementation("org.slf4j:slf4j-api:2.0.16")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")
}

application {
    mainClass.set("exsim.verifier.Verifier")
    applicationDefaultJvmArgs = listOf("-Xmx2g")
}
