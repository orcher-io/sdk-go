package orcher

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// encode is value as JSON, the encoding every Orcher SDK reads and writes.
func encode(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	// The other SDKs write <, > and & as they are.
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// decode reads a value from JSON; no bytes at all are the zero value.
func decode[T any](data []byte) (T, error) {
	var value T
	if len(data) == 0 {
		return value, nil
	}
	err := json.Unmarshal(data, &value)
	return value, err
}

func payloadOf(data []byte) *kernel.Payload {
	return &kernel.Payload{Data: data, Metadata: map[string][]byte{"encoding": []byte("json")}}
}

// firstPayload is the one value a call carries, or nil for none.
func firstPayload(payloads []*kernel.Payload) []byte {
	if len(payloads) == 0 {
		return nil
	}
	return payloads[0].GetData()
}

// optionalDuration is d as a message, or nil when it is not set.
func optionalDuration(d time.Duration) *durationpb.Duration {
	if d == 0 {
		return nil
	}
	return durationpb.New(d)
}

// named is err saying which definition it is about.
func named(what, name string, err error) error {
	return fmt.Errorf("orcher: %s %q: %w", what, name, err)
}
