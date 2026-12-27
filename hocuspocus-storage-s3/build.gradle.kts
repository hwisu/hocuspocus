dependencies {
    api(project(":hocuspocus-core"))
    implementation(platform(libs.netty41.bom)) {
        because("Keep the AWS HTTP transport aligned with the SDK's Netty 4.1 baseline.")
    }
    implementation(libs.aws.s3)
    implementation(libs.kotlinx.coroutines.jdk8)

    constraints {
        implementation(libs.httpclient5) {
            because("Raise the SDK's httpclient5 5.6.4 and httpcore5 5.4.3 to the shared baseline.")
        }
    }
}
