package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type fallbackProbe struct {
	C.Proxy
	calls       atomic.Int32
	dead, stall bool
	fail        error
}

func (p *fallbackProbe) AliveForTestUrl(string) bool { return !p.dead }

func (p *fallbackProbe) DialContext(ctx context.Context, m *C.Metadata) (C.Conn, error) {
	p.calls.Add(1)
	if p.stall {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if p.fail != nil {
		return nil, p.fail
	}
	return p.Proxy.DialContext(ctx, m)
}

func (p *fallbackProbe) ListenPacketContext(ctx context.Context, m *C.Metadata) (C.PacketConn, error) {
	p.calls.Add(1)
	if p.fail != nil {
		return nil, p.fail
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return outbound.NewPacketConn(pc, outbound.NewBase(outbound.BaseOption{Name: p.Name(), Type: C.Socks5, UDP: true})), nil
}

// Smart stores winners across instances. Isolate repeated test runs.
var fallbackGeneration atomic.Uint64

func fallbackPair(t *testing.T, primary, all []C.Proxy) (*Smart, *Smart) {
	t.Helper()
	a, b := newTCPContractGroup(t), newTCPContractGroup(t)
	a.configName = fmt.Sprintf("fallback-test-%d", fallbackGeneration.Add(1))
	b.configName = a.configName
	b.GroupBase = NewGroupBase(GroupBaseOption{Name: t.Name() + "-all", Type: C.Smart, EmptyFallback: smartUDPTestProxy{name: "REJECT"}})
	a.GroupBase = NewGroupBase(GroupBaseOption{Name: t.Name(), Type: C.Smart, EmptyFallback: smartUDPTestProxy{name: "REJECT"}})
	a.providerProxies = primary
	b.providerProxies = all
	a.fallback = &smartFallback{group: adapter.NewProxy(b), noEligible: true, dialFailed: true, on: []string{"no-eligible-candidate", "dial-failed"}}
	return a, b
}

func fallbackMetadata() *C.Metadata {
	return &C.Metadata{NetWork: C.TCP, Type: C.HTTP, Host: "backup.example.com", DstPort: 443, SmartTarget: "fallback"}
}

func TestSmartFallbackTCP(t *testing.T) {
	for _, mode := range []string{"healthy", "empty", "unhealthy", "failure", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			a := &fallbackProbe{Proxy: contractEchoProxy(t, "primary"), dead: mode == "unhealthy", stall: mode == "timeout"}
			b := &fallbackProbe{Proxy: contractEchoProxy(t, "reserve")}
			if mode == "failure" {
				a.fail = errors.New("primary unavailable")
			}
			main, full := fallbackPair(t, []C.Proxy{a}, []C.Proxy{a, b})
			if mode == "empty" {
				main.providerProxies = nil
				full.providerProxies = []C.Proxy{b}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			m := fallbackMetadata()
			conn, err := main.DialContext(ctx, m)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(time.Second))
			requireTCPContractPayload(t, conn, conn.Chains()[0])
			if mode == "healthy" {
				if a.calls.Load() != 1 || b.calls.Load() != 0 || full.memberIndex.Load() != nil {
					t.Fatal("backup participated before failure")
				}
				return
			}
			if mode == "empty" || mode == "unhealthy" {
				if a.calls.Load() != 0 {
					t.Fatal("ineligible dial")
				}
			} else if a.calls.Load() != 1 {
				t.Fatalf("repeated primary %d", a.calls.Load())
			}
			if b.calls.Load() != 1 || len(conn.Chains()) != 3 || conn.Chains()[0] != b.Name() || conn.Chains()[1] != full.Name() || conn.Chains()[2] != main.Name() {
				t.Fatalf("backup calls=%d chain=%q", b.calls.Load(), []string(conn.Chains()))
			}
			target := main.unwrapKey(m)
			if cached, _ := main.store.GetUnwrapResult(main.Name(), main.configName, target); cached != nil {
				t.Fatalf("primary cache polluted: %v", cached)
			}
			if cached, _ := full.store.GetUnwrapResult(full.Name(), full.configName, target); cached == nil || cached[0] != b.Name() {
				t.Fatal("missing backup winner")
			}
			recovered := &fallbackProbe{Proxy: contractEchoProxy(t, "recovered")}
			main.providerProxies = []C.Proxy{recovered}
			second, err := main.DialContext(t.Context(), fallbackMetadata())
			if err != nil {
				t.Fatal(err)
			}
			second.Close()
			if recovered.calls.Load() != 1 || b.calls.Load() != 1 {
				t.Fatal("backup stuck after primary recovery")
			}

		})
	}
}

func TestSmartFallbackBoundaries(t *testing.T) {
	for _, mode := range []string{"pin", "cancel", "policy", "only-empty", "only-failure", "both-fail", "all-overlap", "expired"} {
		t.Run(mode, func(t *testing.T) {
			failed := errors.New("primary failure")
			other := errors.New("backup failure")
			a := &fallbackProbe{Proxy: contractEchoProxy(t, "first"), fail: failed}
			b := &fallbackProbe{Proxy: contractEchoProxy(t, "second"), fail: other}
			main, full := fallbackPair(t, []C.Proxy{a}, []C.Proxy{a, b})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch mode {
			case "pin":
				main.ForceSet(a.Name())
			case "cancel":
				cancel()
			case "expired":
				var stop context.CancelFunc
				ctx, stop = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer stop()
			case "policy":
				a.fail = resolver.ErrIPVersion
			case "only-empty":
				main.fallback.dialFailed = false
			case "only-failure":
				main.fallback.noEligible = false
				a.dead = true
			case "all-overlap":
				full.providerProxies = []C.Proxy{a}
			}
			c, err := main.DialContext(ctx, fallbackMetadata())
			if err == nil || c != nil || a.calls.Load() > 1 {
				t.Fatalf("unexpected result %v, primary attempts %d", err, a.calls.Load())
			}
			if mode == "both-fail" {
				if !errors.Is(err, failed) || !errors.Is(err, other) || b.calls.Load() != 1 {
					t.Fatalf("lost failures: %v", err)
				}
			} else if b.calls.Load() != 0 {
				t.Fatal("unexpected backup dial")
			}
		})
	}
}

func TestSmartFallbackUDP(t *testing.T) {
	for _, mode := range []string{"failure", "unsupported", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			a := &fallbackProbe{Proxy: smartUDPTestProxy{name: "first", udp: mode != "unsupported"}, fail: errors.New("association failed")}
			b := &fallbackProbe{Proxy: smartUDPTestProxy{name: "second", udp: true}}
			main, full := fallbackPair(t, []C.Proxy{a}, []C.Proxy{a, b})
			full.disableUDP = mode == "disabled"
			m := fallbackMetadata()
			m.NetWork = C.UDP
			m.DstIP = netip.MustParseAddr("127.0.0.1")
			pc, err := main.ListenPacketContext(t.Context(), m)
			if mode == "disabled" {
				if err == nil || b.calls.Load() != 0 {
					t.Fatal("bypassed disable-udp")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer pc.Close()
			if b.calls.Load() != 1 || len(pc.Chains()) != 3 || pc.Chains()[1] != full.Name() || pc.Chains()[2] != main.Name() {
				t.Fatalf("UDP chain %q", []string(pc.Chains()))
			}
			server, err := net.ListenPacket("udp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			server.SetDeadline(time.Now().Add(time.Second))
			if _, err = pc.WriteTo([]byte("backup"), server.LocalAddr()); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 32)
			n, _, err := server.ReadFrom(buf)
			if err != nil || string(buf[:n]) != "backup" {
				t.Fatalf("packet delivery: %v", err)
			}
		})
	}
}

func TestSmartFallbackConfig(t *testing.T) {
	backup := newTCPContractGroup(t)
	leaf := contractEchoProxy(t, "exit")
	proxies := map[string]C.Proxy{backup.Name(): adapter.NewProxy(backup), "exit": leaf, "COMPATIBLE": leaf}
	for _, bad := range []map[string]any{
		{"fallback-group": "missing"}, {"fallback-group": "exit"},
		{"fallback-group": "main"}, {"fallback-group": ""},
		{"fallback-on": []any{}}, {"fallback-on": "dial-failed"},
		{"fallback-on": []any{"typo"}}, {"fallback-on": []any{"dial-failed", "dial-failed"}},
		{"type": "select"}, {"proxies": []any{backup.Name()}},
		{"fallback-on": nil}, {"fallback-group": nil},
	} {
		config := map[string]any{"name": "main", "type": "smart", "proxies": []any{"exit"}, "fallback-group": backup.Name(), "fallback-on": []any{"dial-failed"}}
		for k, v := range bad {
			if v == nil {
				delete(config, k)
			} else {
				config[k] = v
			}
		}
		if _, err := ParseProxyGroup(config, proxies, map[string]P.ProxyProvider{}, nil, nil); err == nil {
			t.Fatalf("accepted invalid %v", bad)
		}
	}
	a, _ := fallbackPair(t, []C.Proxy{leaf}, nil)
	raw, err := a.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var info struct {
		FallbackGroup   string
		FallbackOn, All []string
	}
	if err = json.Unmarshal(raw, &info); err != nil || info.FallbackGroup != a.fallback.group.Name() || len(info.FallbackOn) != 2 || len(info.All) != 1 || info.All[0] != "exit" {
		t.Fatalf("status: %s", raw)
	}
}

type fallbackEmptyProvider struct{ P.ProxyProvider }

func (fallbackEmptyProvider) Proxies() []C.Proxy { return nil }
func (fallbackEmptyProvider) Version() uint32    { return 1 }
func (fallbackEmptyProvider) Touch()             {}

func TestSmartFallbackEmptyProvider(t *testing.T) {
	b := &fallbackProbe{Proxy: contractEchoProxy(t, "backup")}
	main, _ := fallbackPair(t, nil, []C.Proxy{b})
	main.providers = []P.ProxyProvider{fallbackEmptyProvider{}}
	main.fallback.dialFailed = false
	if got := main.GetProxies(false); len(got) != 1 || got[0].Name() != "REJECT" {
		t.Fatal("legacy presentation changed")
	}
	conn, err := main.DialContext(t.Context(), fallbackMetadata())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if b.calls.Load() != 1 {
		t.Fatal("synthetic empty fallback masked the empty provider")
	}
}

func TestSmartFallbackExplicitRejectIsNotEmpty(t *testing.T) {
	reserve := &fallbackProbe{Proxy: contractEchoProxy(t, "reserve")}
	reject := adapter.NewProxy(outbound.NewReject())
	main, _ := fallbackPair(t, []C.Proxy{reject}, []C.Proxy{reserve})
	conn, err := main.DialContext(t.Context(), fallbackMetadata())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if reserve.calls.Load() != 0 || len(conn.Chains()) != 2 || conn.Chains()[0] != reject.Name() {
		t.Fatalf("explicit REJECT bypassed: %q", []string(conn.Chains()))
	}
}
func contractEchoProxy(t *testing.T, name string) C.Proxy {
	t.Helper()
	return tcpContractExit(name, func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn(name), nil })
}

func TestSmartFallbackSharedFailure(t *testing.T) {
	a := &fallbackProbe{Proxy: contractEchoProxy(t, "failed")}
	b := &fallbackProbe{Proxy: contractEchoProxy(t, "reserve")}
	main, _ := fallbackPair(t, []C.Proxy{a}, []C.Proxy{a, b})
	m := fallbackMetadata()
	members := main.GetProxies(false)
	main.selectCandidates(m, members, true)
	main.noteElectionFailure(m, members)
	leader, _, err := main.beginElection(t.Context(), m, members)
	if err != nil || leader == nil {
		t.Fatalf("missing leader: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		conn, err := main.DialContext(t.Context(), fallbackMetadata())
		if conn != nil {
			conn.Close()
		}
		done <- err
	}()
	waitElectionState(t, main, main.floodKey(m), func(state *smartElectionState) bool { return state != nil && state.waiters == 1 })
	main.completeElection(leader, false, errors.New("failed primary"), map[string]bool{a.Name(): true})
	if err := <-done; err != nil || a.calls.Load() != 0 || b.calls.Load() != 1 {
		t.Fatalf("shared failure: %v, calls %d/%d", err, a.calls.Load(), b.calls.Load())
	}
}

func TestSmartFallbackCanceledDuringDial(t *testing.T) {
	started := make(chan struct{})
	a := tcpContractExit("blocked", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	b := &fallbackProbe{Proxy: contractEchoProxy(t, "reserve")}
	main, _ := fallbackPair(t, []C.Proxy{a}, []C.Proxy{b})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		c, err := main.DialContext(ctx, fallbackMetadata())
		if c != nil {
			c.Close()
		}
		done <- err
	}()
	select {
	case <-started:
		cancel()
	case <-ctx.Done():
		t.Fatal("primary did not start")
	}
	if err := <-done; !errors.Is(err, context.Canceled) || b.calls.Load() != 0 {
		t.Fatalf("canceled dial: %v, calls %d", err, b.calls.Load())
	}
}
