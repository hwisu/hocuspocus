dependencies {
    api(project(":hocuspocus-core"))
    api(project(":hocuspocus-yks"))
    api(libs.ktor.server.core)
    api(libs.ktor.server.websockets)

    testImplementation(libs.ktor.server.test.host)
    testImplementation(libs.ktor.client.websockets)

    constraints {
        testImplementation(libs.httpclient5) {
            because("Keep the Ktor test host and the AWS client on the same Apache HTTP baseline.")
        }
    }
}
