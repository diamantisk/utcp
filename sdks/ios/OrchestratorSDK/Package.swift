// swift-tools-version:5.9
import PackageDescription

let package = Package(
    name: "OrchestratorSDK",
    platforms: [
        .iOS(.v15),
        .macOS(.v12),
        .tvOS(.v15),
        .watchOS(.v8)
    ],
    products: [
        .library(
            name: "OrchestratorSDK",
            targets: ["OrchestratorSDK"]),
    ],
    dependencies: [
        .package(url: "https://github.com/daltoniam/Starscream.git", from: "4.0.6")
    ],
    targets: [
        .target(
            name: "OrchestratorSDK",
            dependencies: ["Starscream"]),
        .testTarget(
            name: "OrchestratorSDKTests",
            dependencies: ["OrchestratorSDK"]),
    ]
)
