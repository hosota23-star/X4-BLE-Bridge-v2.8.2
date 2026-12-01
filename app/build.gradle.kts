plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "com.x4tether.bridge"
    compileSdk = 35

    defaultConfig {
        applicationId = "com.x4tether.bridge"
        minSdk = 31
        targetSdk = 35
        versionCode = 13
        versionName = "2.8.0"
    }

    buildTypes {
        release {
            isMinifyEnabled = false
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }
}

dependencies {
}
