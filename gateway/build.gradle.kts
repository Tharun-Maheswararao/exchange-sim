plugins {
    application
}

dependencies {
    implementation(project(":protocol"))
    implementation("org.apache.kafka:kafka-clients:4.1.0")
    implementation("io.netty:netty-handler:4.1.115.Final")
    implementation("io.netty:netty-codec:4.1.115.Final")
    implementation("org.slf4j:slf4j-api:2.0.16")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.16")
}

application {
    mainClass.set("exsim.gateway.GatewayServer")
}
