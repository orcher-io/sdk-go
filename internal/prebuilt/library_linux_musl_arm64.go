//go:build linux && orcher_musl

package prebuilt

import native "github.com/orcher-io/sdk-go-native/linux_musl_arm64"

var compressed, version = native.Library, native.Version
