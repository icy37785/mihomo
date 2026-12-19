package adapter

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestSmartRouteIdentity(t *testing.T) {
	nodes := map[string]C.Proxy{}
	parse := func(name, host, typ, via string) *Proxy {
		p, err := ParseProxy(map[string]any{"name": name, "server": host, "port": 1234, "type": typ, "dialer-proxy": via}, WithProviderName("test"), WithDialerProxyResolver(func(name string) (C.Proxy, bool) { q, ok := nodes[name]; return q, ok }))
		require.NoError(t, err)
		t.Cleanup(func() { p.Close() })
		return p.(*Proxy)
	}
	nodes["first"] = parse("first", "a.example", "http", "")
	v := parse("exit", "proxy.example", "socks5", "first")
	id := v.SmartRouteID()
	require.Equal(t, id, parse("rename", "proxy.example", "socks5", "first").SmartRouteID())
	require.NotEqual(t, id, parse("exit", "proxy.example", "http", "first").SmartRouteID())
	require.NotEqual(t, id, parse("exit", "other.example", "socks5", "first").SmartRouteID())
	require.NotEqual(t, id, parse("exit", "proxy.example", "socks5", "").SmartRouteID())
	nodes["first"] = parse("first", "b.example", "http", "")
	require.NotEqual(t, id, v.SmartRouteID())
}
