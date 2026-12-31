package orcher

import (
	"cmp"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// The settings that a client or a worker takes from the environment when the
// code gives none. Every SDK reads the same ones.
const (
	serverURLVariable   = "ORCHER_SERVER_URL"
	namespaceVariable   = "ORCHER_NAMESPACE"
	apiKeyVariable      = "ORCHER_API_KEY"
	versionIDVariable   = "ORCHER_VERSION_ID"
	maxLiveRunsVariable = "ORCHER_MAX_LIVE_RUNS"
)

// fromEnvironment is a variable's value. One that is blank is as good as unset.
func fromEnvironment(variable string) string { return strings.TrimSpace(os.Getenv(variable)) }

func orServerURL(url string) string {
	return cmp.Or(url, fromEnvironment(serverURLVariable), defaultServerURL)
}

func orNamespace(namespace string) string {
	return cmp.Or(namespace, fromEnvironment(namespaceVariable), defaultNamespace)
}

// apiKey is the key to send. Where none is wanted, that also goes for the
// environment's.
func apiKey(key string, none bool) string {
	if none {
		return ""
	}
	return cmp.Or(key, fromEnvironment(apiKeyVariable))
}

// environmentLiveRuns is ORCHER_MAX_LIVE_RUNS, or 0 when it is not set.
func environmentLiveRuns() (uint32, error) {
	value := fromEnvironment(maxLiveRunsVariable)
	if value == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("the environment variable %s must be a number of at least 0, not %q", maxLiveRunsVariable, value)
	}
	return uint32(n), nil
}
