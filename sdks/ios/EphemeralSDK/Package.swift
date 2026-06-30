// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "EphemeralSDK",
    platforms: [
        .iOS(.v15),
        .macOS(.v12)
    ],
    products: [
        .library(
            name: "EphemeralSDK",
            targets: ["EphemeralSDK"]
        ),
    ],
    dependencies: [
        // gRPC Swift
        .package(url: "https://github.com/grpc/grpc-swift.git", from: "1.20.0"),
        // WebSocket (Starscream)
        .package(url: "https://github.com/daltoniam/Starscream.git", from: "4.0.0"),
    ],
    targets: [
        .target(
            name: "EphemeralSDK",
            dependencies: [
                .product(name: "GRPC", package: "grpc-swift"),
                .product(name: "Starscream", package: "Starscream"),
            ]
        ),
        .testTarget(
            name: "EphemeralSDKTests",
            dependencies: ["EphemeralSDK"]
        ),
    ]
)
