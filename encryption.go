package orcher

import (
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/orcher-io/sdk-go/internal/proto/host"
)

// encryptionKeyLength is the length of an AES-256 key in bytes.
const encryptionKeyLength = 32

// Encryption encrypts every payload with AES-256-GCM before it is sent to the
// engine, and decrypts it when it comes back: the inputs and results of
// workflows, tasks and actors, events, queries, updates and state. The engine
// never has the key. Names, ids, headers and error messages are not encrypted,
// so keep secrets out of those.
//
//	encryption := &orcher.Encryption{Key: key, KeyID: "2026-12"}
//	client, err := orcher.NewClient(ctx, orcher.ClientConfig{Encryption: encryption})
//	worker, err := orcher.NewWorkerBuilder().Encryption(encryption).TaskQueue("orders").Build(ctx)
//
// A client and the workers it works with need the same key. What a worker
// cannot decrypt does not fail: it waits for a worker that can.
//
// To change the key, give the new one another KeyID and keep the old one in
// DecryptionKeys. Only payloads encrypted with a KeyID name their key, so set
// one from the start.
type Encryption struct {
	// Key is 32 bytes. Make one with GenerateEncryptionKey and keep it where
	// secrets are kept.
	Key []byte `json:"-"`
	// KeyID names the key. It is stored with each payload, not encrypted.
	KeyID string
	// DecryptionKeys are keys that are no longer used to encrypt, by id, to
	// read what they encrypted.
	DecryptionKeys map[string][]byte `json:"-"`
	// RejectUnencrypted refuses a payload that is not encrypted. Otherwise it
	// is read as it is, so that runs from before there was encryption go on;
	// but then whoever can write to the engine's storage can put a value of
	// their own in the place of an encrypted one. Set it once every open run,
	// client and worker encrypts. A refused payload is treated like one that
	// cannot be decrypted.
	//
	// A missing value and null are still read, so do not take a missing value
	// for a yes.
	RejectUnencrypted bool
}

// GenerateEncryptionKey makes a random key for Encryption.
func GenerateEncryptionKey() []byte {
	key := make([]byte, encryptionKeyLength)
	rand.Read(key) // never fails
	return key
}

// String describes the encryption without its keys.
func (e Encryption) String() string {
	return fmt.Sprintf("Encryption(key hidden, id %q, also decrypts %q, rejects unencrypted %v)",
		e.KeyID, slices.Sorted(maps.Keys(e.DecryptionKeys)), e.RejectUnencrypted)
}

// GoString is String.
func (e Encryption) GoString() string { return e.String() }

// LogValue is String, for a log.
func (e Encryption) LogValue() slog.Value { return slog.StringValue(e.String()) }

func (e *Encryption) check() error {
	var problems []error
	key := func(what string, key []byte) {
		if len(key) != encryptionKeyLength {
			problems = append(problems, fmt.Errorf("%s must be %d bytes, got %d", what, encryptionKeyLength, len(key)))
		}
	}
	key("the encryption key", e.Key)
	if e.KeyID != "" && strings.TrimSpace(e.KeyID) == "" {
		problems = append(problems, errors.New("the encryption key's id is blank"))
	}
	for _, id := range slices.Sorted(maps.Keys(e.DecryptionKeys)) {
		key(fmt.Sprintf("the decryption key %q", id), e.DecryptionKeys[id])
		switch {
		case strings.TrimSpace(id) == "":
			problems = append(problems, errors.New("a decryption key's id is blank"))
		case id == e.KeyID:
			problems = append(problems, fmt.Errorf("a decryption key has the encryption key's id, %q", id))
		}
	}
	return errors.Join(problems...)
}

// Compression is how payloads are compressed before they are sent, and before
// they are encrypted. A client and the workers it works with need the same.
type Compression int

const (
	// NoCompression sends payloads as they are. It is the default.
	NoCompression Compression = iota
	// Gzip compresses with gzip.
	Gzip
)

// payloadSeal is encryption and compression as sdk-core takes them, or nil for
// neither.
func payloadSeal(encryption *Encryption, compression Compression) (*host.PayloadSeal, error) {
	if encryption == nil && compression == NoCompression {
		return nil, nil
	}
	seal := &host.PayloadSeal{}
	switch compression {
	case NoCompression:
	case Gzip:
		seal.Compression = host.PayloadCompression_PAYLOAD_COMPRESSION_GZIP
	default:
		return nil, fmt.Errorf("there is no Compression %d", compression)
	}
	if encryption != nil {
		if err := encryption.check(); err != nil {
			return nil, err
		}
		seal.EncryptionKey, seal.KeyId, seal.DecryptionKeys = encryption.Key, encryption.KeyID, encryption.DecryptionKeys
		seal.RejectUnencrypted = encryption.RejectUnencrypted
	}
	return seal, nil
}
