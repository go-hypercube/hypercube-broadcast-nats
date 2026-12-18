package nats

import (
	"strings"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// OptionsFromConfig reads explicit BROADCAST_* limits, required comma-separated
// NATS URLs and optional username/password or token. It performs no environment
// lookups, network I/O, callback installation or TLS trust configuration.
func OptionsFromConfig(c config.Config) (Options, error) {
	shared, err := broadcast.FanoutOptionsFromConfig(c)
	o := Options{Fanout: shared}
	if err != nil {
		return o, err
	}
	raw, ok := c.Lookup("BROADCAST_NATS_URLS")
	if !ok {
		return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrMissingKey)
	}
	for _, part := range strings.Split(raw, ",") {
		endpoint := strings.TrimSpace(part)
		if endpoint == "" {
			return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
		}
		o.ClientOptions.Servers = append(o.ClientOptions.Servers, endpoint)
	}
	for _, item := range []struct {
		key    string
		target *string
	}{{"BROADCAST_NATS_USERNAME", &o.ClientOptions.User}, {"BROADCAST_NATS_PASSWORD", &o.ClientOptions.Password}, {"BROADCAST_NATS_TOKEN", &o.ClientOptions.Token}} {
		if value, ok := c.Lookup(item.key); ok {
			if value == "" {
				return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
			}
			*item.target = value
		}
	}
	result, err := normalize(o)
	if err != nil {
		return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
	}
	return result, nil
}
