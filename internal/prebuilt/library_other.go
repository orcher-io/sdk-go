//go:build !((linux || darwin || windows) && (amd64 || arm64))

package prebuilt

var (
	compressed []byte
	version    string
)
