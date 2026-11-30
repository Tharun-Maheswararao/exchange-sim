plugins {
    application
}

dependencies {
    implementation(project(":risk-lib"))
    implementation("org.apache.kafka:kafka-clients:4.2.1")
    implementation("io.netty:netty-handler:4.1.115.Final")
    implementation("io.netty:netty-codec:4.1.115.Final")
    implementation("org.slf4j:slf4j-api:2.0.16")
    implementation("org.hdrhistogram:HdrHistogram:2.2.2")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")
    runtimeOnly("org.postgresql:postgresql:42.7.4")
}

application {
    mainClass.set("exsim.gateway.GatewayServer")
}
