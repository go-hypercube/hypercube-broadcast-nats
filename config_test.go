package nats

import (
	"errors"
	"testing"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// settings is an explicit immutable configuration fixture.
type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }
func TestNATSConfiguration(t *testing.T) {
	o, err := OptionsFromConfig(settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_NATS_URLS": " nats://one:1, tls://two:2 ", "BROADCAST_NATS_TOKEN": "secret"})
	if err != nil || len(o.ClientOptions.Servers) != 2 || o.ClientOptions.Servers[0] != "nats://one:1" || o.ClientOptions.Servers[1] != "tls://two:2" || o.ClientOptions.Token != "secret" {
		t.Fatal("configuration lost", err)
	}
	for _, c := range []config.Config{nil, settings(nil), settings{"BROADCAST_NAMESPACE": "test"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_NATS_URLS": ""}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_NATS_URLS": "nats://one:1,,nats://two:2"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_NATS_URLS": "ws://one:1"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_NATS_URLS": "nats://one:1", "BROADCAST_NATS_USERNAME": "user", "BROADCAST_NATS_TOKEN": "token"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_NATS_URLS": "nats://user:pass@one:1", "BROADCAST_NATS_TOKEN": "token"}} {
		if _, err := OptionsFromConfig(c); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
}
