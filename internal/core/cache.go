package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
)

// cached writes image to the user's cache directory, where platforms that load
// a library only from a file can load it, and returns its path. The directory
// is named by the image's hash, so SDK versions never share a file.
func cached(image []byte, name string) (string, error) {
	root, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("finding the user's cache directory: %w", err)
	}
	return cachedIn(root, image, name)
}

func cachedIn(root string, image []byte, name string) (string, error) {
	sum := sha256.Sum256(image)
	dir := filepath.Join(root, "orcher", "core", hex.EncodeToString(sum[:]))
	path := filepath.Join(dir, name)
	// What is there is loaded into this process, so it is compared in full,
	// not trusted by its name.
	if have, err := os.ReadFile(path); err == nil && bytes.Equal(have, image) {
		return path, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	// Written aside and renamed, so another process never loads half a file.
	file, err := os.CreateTemp(dir, name+".*")
	if err != nil {
		return "", err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(image)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		// On Windows a library another process has loaded cannot be replaced;
		// that is fine when it is this one.
		if have, readErr := os.ReadFile(path); readErr == nil && bytes.Equal(have, image) {
			return path, nil
		}
		return "", err
	}
	return path, nil
}
