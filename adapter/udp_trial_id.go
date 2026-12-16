package adapter

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// Keep receipt identifiers unlinkable across process restarts. No addresses,
// credentials or reusable hashes of credentials are exported.
var udpTrialSecret = func() []byte {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil
	}
	return key[:]
}()

func (p *Proxy) UDPTrialID() string { return p.udpTrialID }

func udpTrialIdentity(mapping map[string]any, provider string) string {
	source, _ := mapping["x-localclash-source"].(string)
	server, _ := mapping["server"].(string)
	if len(udpTrialSecret) == 0 || len(source) != 64 || server == "" || mapping["port"] == nil {
		return ""
	}
	if _, err := hex.DecodeString(source); err != nil {
		return ""
	}
	// Include transport options and credentials so a reused address or name
	// cannot inherit the previous endpoint's failures.
	options := make(map[string]any, len(mapping))
	for key, value := range mapping {
		if key != "name" {
			options[key] = value
		}
	}
	mac := hmac.New(sha256.New, udpTrialSecret)
	if err := json.NewEncoder(mac).Encode([]any{provider, options}); err != nil {
		return ""
	}
	return hex.EncodeToString(mac.Sum(nil)[:16])
}
