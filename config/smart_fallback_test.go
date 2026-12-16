package config

import (
	"encoding/json"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestSmartFallbackDependencies(t *testing.T) {
	group := func(name, backup string, members ...string) map[string]any {
		return map[string]any{"name": name, "type": "smart", "proxies": members, "fallback-group": backup}
	}
	main := group("main", "all", "a")
	ordered := []map[string]any{main, group("all", "", "a", "b")}
	if err := proxyGroupsDagSort(ordered); err != nil || ordered[0]["name"] != "all" || len(main["proxies"].([]string)) != 1 {
		t.Fatalf("wrong order or mutated members %v: %v", ordered, err)
	}
	for _, cycle := range [][]map[string]any{
		{group("main", "main", "a")},
		{group("main", "all", "a"), group("all", "main", "b")},
		{group("main", "all"), group("all", "", "middle"), group("middle", "", "main")},
	} {
		if err := proxyGroupsDagSort(cycle); err == nil {
			t.Fatalf("accepted loop %v", cycle)
		}
	}
}

func TestSmartFallbackYAML(t *testing.T) {
	old := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	defer C.SetHomeDir(old)
	raw, err := UnmarshalRawConfig([]byte(`
proxy-groups:
  - name: primary
    type: smart
    use: [qualified]
    fallback-group: reserve
    fallback-on: [no-eligible-candidate, dial-failed]
  - name: reserve
    type: smart
    lazy: false
    proxies: [REJECT]
proxy-providers:
  qualified:
    type: inline
    payload:
      - {name: first, type: http, server: 127.0.0.1, port: 1}
`))
	if err != nil {
		t.Fatal(err)
	}
	ps, _, err := parseProxies(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer ps["primary"].Close()
	defer ps["reserve"].Close()
	data, err := ps["primary"].MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var status struct {
		FallbackGroup   string
		FallbackOn, All []string
	}
	if err = json.Unmarshal(data, &status); err != nil || status.FallbackGroup != "reserve" || len(status.FallbackOn) != 2 || len(status.All) != 1 || status.All[0] != "first" {
		t.Fatalf("bad parsed group: %s", data)
	}
}
