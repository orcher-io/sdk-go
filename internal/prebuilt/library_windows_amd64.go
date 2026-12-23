package prebuilt

import native "github.com/orcher-io/sdk-go-native/windows_amd64"

var compressed, version = native.Library, native.Version
