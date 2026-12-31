package orcher

import (
	"strings"
	"testing"
)

// setEnvironment sets these variables and no others that are read.
func setEnvironment(t *testing.T, variables map[string]string) {
	t.Helper()
	for _, name := range []string{serverURLVariable, namespaceVariable, apiKeyVariable, versionIDVariable, maxLiveRunsVariable} {
		t.Setenv(name, variables[name])
	}
}

func TestSettingsComeFromCodeThenTheEnvironmentThenDefaults(t *testing.T) {
	type settings struct {
		url, namespace, key string
		liveRuns            uint32
	}
	full := map[string]string{
		serverURLVariable: "https://engine.example ", namespaceVariable: " shop", apiKeyVariable: "from-env\n", maxLiveRunsVariable: " 200 ",
	}
	blank := map[string]string{serverURLVariable: " ", namespaceVariable: " ", apiKeyVariable: " ", maxLiveRunsVariable: " "}
	inCode := func(b *WorkerBuilder) *WorkerBuilder {
		return b.ServerURL("http://code:1").Namespace("code").APIKey("in-code").MaxLiveRuns(0)
	}
	empty := func(b *WorkerBuilder) *WorkerBuilder { return b.ServerURL("").Namespace("").APIKey("") }
	defaults := settings{url: "http://localhost:50051", namespace: "default"}
	fromEnv := settings{"https://engine.example", "shop", "from-env", 200}

	for name, test := range map[string]struct {
		variables map[string]string
		code      func(*WorkerBuilder) *WorkerBuilder
		want      settings
	}{
		"nothing is set":            {nil, nil, defaults},
		"the variables are blank":   {blank, nil, defaults},
		"the variables are set":     {full, nil, fromEnv},
		"the code gives empty ones": {full, empty, fromEnv},
		"the code sets them":        {full, inCode, settings{"http://code:1", "code", "in-code", 0}},
	} {
		t.Run(name, func(t *testing.T) {
			setEnvironment(t, test.variables)
			b := NewWorkerBuilder()
			if test.code != nil {
				b = test.code(b)
			}
			c := b.options.GetConnection()
			if got := (settings{c.GetUrl(), c.GetNamespace(), c.GetApiKey(), b.options.GetMaxLiveRuns()}); got != test.want {
				t.Errorf("the worker has %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestAClientsSettingsComeFromTheEnvironment(t *testing.T) {
	setEnvironment(t, map[string]string{serverURLVariable: "https://engine.example", namespaceVariable: "shop", apiKeyVariable: "secret"})
	got := ClientConfig{}.connection()
	if got.GetUrl() != "https://engine.example" || got.GetNamespace() != "shop" || got.GetApiKey() != "secret" {
		t.Errorf("got %v", got)
	}
	if s := (ClientConfig{}).String(); !strings.Contains(s, `"https://engine.example", namespace "shop", API key hidden`) || strings.Contains(s, "secret") {
		t.Errorf("described as %s", s)
	}
	got = ClientConfig{ServerURL: "http://code:1", Namespace: "code", APIKey: "in-code"}.connection()
	if got.GetUrl() != "http://code:1" || got.GetNamespace() != "code" || got.GetApiKey() != "in-code" {
		t.Errorf("with settings in code, got %v", got)
	}
}

func TestANumberOfLiveRunsThatIsNoneIsRefused(t *testing.T) {
	for _, value := range []string{"many", "-1", "1.5", "99999999999"} {
		setEnvironment(t, map[string]string{maxLiveRunsVariable: value})
		_, err := NewWorkerBuilder().TaskQueue("q").Build(t.Context())
		if err == nil || !strings.Contains(err.Error(), maxLiveRunsVariable) {
			t.Errorf("%q: got %v", value, err)
		}
		_, err = NewWorkerBuilder().TaskQueue("q").MaxLiveRuns(5).Build(t.Context())
		if err != nil && strings.Contains(err.Error(), maxLiveRunsVariable) {
			t.Errorf("%q, with a number in code: %v", value, err)
		}
	}
}

func TestNoAPIKeyIsNotTheEnvironments(t *testing.T) {
	setEnvironment(t, map[string]string{apiKeyVariable: "first-engines"})

	config := ClientConfig{NoAPIKey: true}
	if key := config.connection().GetApiKey(); key != "" {
		t.Errorf("the client sends %q", key)
	}
	if s := config.String(); !strings.Contains(s, "API key none") {
		t.Errorf("described as %s", s)
	}
	config.APIKey = "in-code"
	if _, err := NewClient(t.Context(), config); err == nil || !strings.Contains(err.Error(), "NoAPIKey") {
		t.Errorf("with a key and NoAPIKey: %v", err)
	}

	for name, test := range map[string]struct {
		builder *WorkerBuilder
		want    string
	}{
		"NoAPIKey":                        {NewWorkerBuilder().NoAPIKey(), ""},
		"NoAPIKey after a key":            {NewWorkerBuilder().APIKey("in-code").NoAPIKey(), ""},
		"NoAPIKey and then an empty key":  {NewWorkerBuilder().NoAPIKey().APIKey(""), ""},
		"NoAPIKey and then a key in code": {NewWorkerBuilder().NoAPIKey().APIKey("in-code"), "in-code"},
	} {
		if key := test.builder.options.GetConnection().GetApiKey(); key != test.want {
			t.Errorf("%s: the worker sends %q, want %q", name, key, test.want)
		}
	}
	if s := NewWorkerBuilder().NoAPIKey().String(); !strings.Contains(s, "API key none") {
		t.Errorf("described as %s", s)
	}
}
