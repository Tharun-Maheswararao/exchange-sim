plugins {
    application
}

dependencies {
    implementation(project(":protocol"))
}

application {
    mainClass.set("exsim.replayer.Replayer")
    applicationDefaultJvmArgs = listOf("-Xmx1g")
}
