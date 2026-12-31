package orcher

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestSettingsAreShownWithoutTheirSecrets(t *testing.T) {
	const apiKey, clientKey, encryptionKey = "an-api-key-to-hide", "a-client-key-to-hide", "an-encryption-key-to-hide-32byte"
	config := ClientConfig{
		ServerURL:  "https://engine.example",
		APIKey:     apiKey,
		TLS:        &TLSConfig{ClientCert: []byte("a certificate"), ClientKey: []byte(clientKey), DomainName: "engine.internal"},
		Encryption: &Encryption{Key: []byte(encryptionKey), KeyID: "2026-12"},
	}
	task := Task("shown", func(TaskContext, empty) (empty, error) { return empty{}, nil })
	builder := NewWorkerBuilder().APIKey(apiKey).TLS(*config.TLS).Encryption(config.Encryption).TaskQueue("orders").Tasks(task)
	worker, err := builder.Build(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(t.Context(), ClientConfig{APIKey: apiKey})
	if err != nil {
		t.Fatal(err)
	}
	type settings struct{ Client ClientConfig }

	for name, value := range map[string]any{
		"config": config, "config pointer": &config, "config in a struct": settings{config},
		"TLS": *config.TLS, "TLS pointer": config.TLS,
		"builder": builder, "builder value": *builder, "worker": worker, "client": client,
	} {
		var shown []string
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
			shown = append(shown, fmt.Sprintf(verb, value))
		}
		var log strings.Builder
		slog.New(slog.NewTextHandler(&log, nil)).Info("text", "value", value)
		slog.New(slog.NewJSONHandler(&log, nil)).Info("json", "value", value)
		shown = append(shown, log.String())
		if data, err := json.Marshal(value); err == nil {
			shown = append(shown, string(data))
		}
		for _, text := range shown {
			for _, secret := range []string{apiKey, clientKey, encryptionKey} {
				// Bytes are printed as numbers, in hex or in base64.
				numbers := strings.Trim(fmt.Sprint([]byte(secret)), "[]")
				for _, form := range []string{secret, numbers, fmt.Sprintf("%x", secret), base64.StdEncoding.EncodeToString([]byte(secret))} {
					if strings.Contains(text, form) {
						t.Errorf("the %s shows a secret: %s", name, text)
					}
				}
			}
		}
	}

	for _, want := range []string{"https://engine.example", "API key hidden", "client key hidden", "engine.internal", "2026-12"} {
		if text := config.String(); !strings.Contains(text, want) {
			t.Errorf("%q is not in %s", want, text)
		}
	}
	if text := (ClientConfig{}).String(); !strings.Contains(text, "API key none") {
		t.Errorf("without a key: %s", text)
	}
}

func TestSettingsAreReadFromJSONWithTheirSecrets(t *testing.T) {
	var config ClientConfig
	if err := json.Unmarshal([]byte(`{"ServerURL":"https://engine.example","APIKey":"key","TLS":{"ClientKey":"a2V5"}}`), &config); err != nil {
		t.Fatal(err)
	}
	if config.APIKey != "key" || string(config.TLS.ClientKey) != "key" {
		t.Error("the keys were not read")
	}
	data, err := json.Marshal(config)
	if err != nil || !strings.Contains(string(data), "engine.example") || strings.Contains(string(data), `"APIKey"`) {
		t.Errorf("%s, %v", data, err)
	}
}
