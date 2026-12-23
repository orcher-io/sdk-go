//go:build !orcher_musl

package prebuilt

import native "github.com/orcher-io/sdk-go-native/linux_amd64"

var compressed, version = native.Library, native.Version
