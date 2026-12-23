package prebuilt

import native "github.com/orcher-io/sdk-go-native/darwin_amd64"

var compressed, version = native.Library, native.Version
