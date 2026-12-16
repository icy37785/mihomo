package adapter

import (
	"strings"
	"testing"
)

func TestExternalRewardsUDPEndpointIdentity(t *testing.T) {
	m := map[string]any{"type": "socks5", "server": "127.0.0.1", "port": 1234, "name": "a", "password": "example"}
	if udpTrialIdentity(m, "") != "" {
		t.Fatal("legacy unscoped proxy")
	}
	m["x-localclash-source"] = strings.Repeat("a", 64)
	id := udpTrialIdentity(m, "")
	m["name"] = "renamed"
	p, err := ParseProxy(m)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if len(id) != 32 || p.(interface{ UDPTrialID() string }).UDPTrialID() != id || udpTrialIdentity(m, "pool") == id {
		t.Fatal("parse, provider or rename")
	}
	for key, value := range map[string]any{"x-localclash-source": strings.Repeat("b", 64), "server": "localhost", "port": 2345, "type": "ss", "password": "other"} {
		original := m[key]
		m[key] = value
		if next := udpTrialIdentity(m, ""); next == id || next == "" {
			t.Fatal(key)
		}
		m[key] = original
	}
}
