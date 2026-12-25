package orcher

import (
	"encoding/json"
	"fmt"
	"log/slog"
)

// given says whether a setting that is not to be shown is there.
func given[T ~string | ~[]byte](secret T) string {
	if len(secret) == 0 {
		return "none"
	}
	return "hidden"
}

// String describes the settings without the API key and the keys of TLS and
// Encryption.
func (c ClientConfig) String() string {
	return fmt.Sprintf("ClientConfig(server %q, namespace %q, API key %s, organization %q, TLS %v, encryption %v, compression %d, connection timeout %s)",
		orDefault(c.ServerURL, defaultServerURL), orDefault(c.Namespace, defaultNamespace), given(c.APIKey), c.OrganizationID,
		c.TLS, c.Encryption, c.Compression, c.ConnectionTimeout)
}

// GoString is String.
func (c ClientConfig) GoString() string { return c.String() }

// LogValue is String, for a log.
func (c ClientConfig) LogValue() slog.Value { return slog.StringValue(c.String()) }

// MarshalJSON leaves the API key out. Reading JSON still takes one.
func (c ClientConfig) MarshalJSON() ([]byte, error) {
	type fields ClientConfig
	return json.Marshal(struct {
		fields
		APIKey string `json:",omitempty"` // in place of the one in fields
	}{fields: fields(c)})
}

// String describes the settings without the client's key.
func (c TLSConfig) String() string {
	return fmt.Sprintf("TLSConfig(authority of %d bytes, client certificate of %d bytes, client key %s, domain name %q)",
		len(c.CACert), len(c.ClientCert), given(c.ClientKey), c.DomainName)
}

// GoString is String.
func (c TLSConfig) GoString() string { return c.String() }

// LogValue is String, for a log.
func (c TLSConfig) LogValue() slog.Value { return slog.StringValue(c.String()) }

// MarshalJSON leaves the client's key out. Reading JSON still takes one.
func (c TLSConfig) MarshalJSON() ([]byte, error) {
	type fields TLSConfig
	return json.Marshal(struct {
		fields
		ClientKey []byte `json:",omitempty"` // in place of the one in fields
	}{fields: fields(c)})
}

// String names the engine and the task queue, and leaves out the API key and
// the keys of TLS and Encryption.
func (b WorkerBuilder) String() string {
	connection := b.options.GetConnection()
	return fmt.Sprintf("WorkerBuilder(server %q, namespace %q, API key %s, task queue %q, encryption %v)",
		connection.GetUrl(), connection.GetNamespace(), given(connection.GetApiKey()), b.options.GetTaskQueue(), b.encryption)
}

// GoString is String.
func (b WorkerBuilder) GoString() string { return b.String() }

// LogValue is String, for a log.
func (b WorkerBuilder) LogValue() slog.Value { return slog.StringValue(b.String()) }
