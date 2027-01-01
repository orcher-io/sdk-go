module github.com/orcher-io/sdk-go/orcherotel

go 1.27

require (
	github.com/orcher-io/sdk-go v0.2.2
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/sdk v1.48.0
	go.opentelemetry.io/otel/sdk/metric v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/ebitengine/purego v0.11.3 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/orcher-io/sdk-go-native/darwin_amd64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/darwin_arm64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/linux_amd64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/linux_arm64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/linux_musl_amd64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/linux_musl_arm64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/windows_amd64 v0.30.2 // indirect
	github.com/orcher-io/sdk-go-native/windows_arm64 v0.30.2 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// In this repository, the SDK next to it. Programs that use the package get
// the version above, or a later one.
replace github.com/orcher-io/sdk-go => ../
