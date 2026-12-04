package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	C "github.com/metacubex/mihomo/constant"
)

func auditMetadata() *C.Metadata {
	return &C.Metadata{Host: "audit.example.org", DstPort: 443, NetWork: C.TCP, SmartTarget: "audit-target"}
}

func TestMaintenanceAuditCanceledWinner(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("prior-deadline=%t", expired), func(t *testing.T) {
			var attempts int
			p := smartTCPTestProxy{
				smartUDPTestProxy: smartUDPTestProxy{name: "cached"},
				dial: func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
					attempts++
					<-ctx.Done()
					return nil, ctx.Err()
				},
			}
			s := smartUDPTestGroup(t, p)
			metadata := auditMetadata()
			key := s.unwrapKey(metadata)
			s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{p})
			var ctx context.Context
			var cancel context.CancelFunc
			if expired {
				ctx, cancel = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			} else {
				ctx, cancel = context.WithCancel(t.Context())
				cancel()
			}
			defer cancel()
			_, _ = s.DialContext(ctx, metadata)
			current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
			if attempts != 0 || len(current) != 1 || current[0] != p.Name() {
				t.Fatalf("already-ended request: attempts=%d winner=%v; want 0 attempts and original winner", attempts, current)
			}
		})
	}
}

func TestMaintenanceAuditOlderFailureKeepsReplacement(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	p := smartTCPTestProxy{
		smartUDPTestProxy: smartUDPTestProxy{name: "cached"},
		dial: func(_ context.Context, _ *C.Metadata) (C.Conn, error) {
			close(started)
			<-release
			return nil, context.DeadlineExceeded
		},
	}
	s := smartUDPTestGroup(t, p)
	metadata := auditMetadata()
	key := s.unwrapKey(metadata)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{p})
	done := make(chan error, 1)
	go func() {
		_, err := s.DialContext(t.Context(), metadata)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("cached candidate was never attempted")
	}
	// The later request installed a new cache entry for the same node.
	s.store.DeleteUnwrapResult(s.Name(), s.configName, key)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{p})
	close(release)
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected dial error: %v", err)
	}
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	if len(current) != 1 || current[0] != p.Name() {
		t.Fatalf("late failure erased a newer same-name winner: %v", current)
	}
}

func TestSmartTCPDeadlineAndCancellationCacheScope(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dialErr error
		keepTCP bool
	}{
		{"deadline", context.DeadlineExceeded, false},
		{"cancel", context.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p := smartTCPTestProxy{
				smartUDPTestProxy: smartUDPTestProxy{name: "cached", udp: true},
				dial: func(context.Context, *C.Metadata) (C.Conn, error) {
					if tc.keepTCP {
						cancel()
					}
					return nil, tc.dialErr
				},
			}
			s := smartUDPTestGroup(t, p)
			metadata := auditMetadata()
			udp := metadata.Clone()
			udp.NetWork = C.UDP
			tcpKey, udpKey := s.unwrapKey(metadata), s.unwrapKey(udp)
			s.store.StoreUnwrapResult(s.Name(), s.configName, tcpKey, []C.Proxy{p})
			s.store.StoreUnwrapResult(s.Name(), s.configName, udpKey, []C.Proxy{p})
			_, err := s.DialContext(ctx, metadata)
			if !errors.Is(err, tc.dialErr) {
				t.Fatalf("dial error = %v, want %v", err, tc.dialErr)
			}
			tcpWinner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, tcpKey)
			udpWinner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, udpKey)
			if (len(tcpWinner) == 1) != tc.keepTCP || len(udpWinner) != 1 {
				t.Fatalf("unexpected winners after %s: TCP %v, UDP %v", tc.name, tcpWinner, udpWinner)
			}
		})
	}
}

func TestMaintenanceAuditFloodExploresBeyondFirstCohort(t *testing.T) {
	for _, size := range []int{50, 2377} {
		t.Run(fmt.Sprint(size), func(t *testing.T) { testSmartFloodExploration(t, size) })
	}
}

func testSmartFloodExploration(t *testing.T, size int) {
	rejected := errors.New("destination rejected")
	proxies := make([]C.Proxy, size)
	adapter := outbound.NewBase(outbound.BaseOption{Name: "working", Type: C.Compatible})
	for i := range proxies {
		proxies[i] = smartTCPTestProxy{
			smartUDPTestProxy: smartUDPTestProxy{name: fmt.Sprintf("proxy-%02d", i)},
			dial: func(_ context.Context, _ *C.Metadata) (C.Conn, error) {
				return nil, rejected
			},
		}
	}
	proxies[len(proxies)-1] = smartTCPTestProxy{
		smartUDPTestProxy: smartUDPTestProxy{name: adapter.Name()},
		dial: func(_ context.Context, _ *C.Metadata) (C.Conn, error) {
			conn, peer := net.Pipe()
			t.Cleanup(func() { _ = peer.Close() })
			return outbound.NewConn(conn, adapter), nil
		},
	}
	s := smartUDPTestGroup(t, proxies...)
	s.suppressStats.Store(true)
	for attempt := 0; attempt < (size+maxSelected-1)/maxSelected; attempt++ {
		conn, err := s.DialContext(t.Context(), auditMetadata())
		if err == nil {
			_ = conn.Close()
			return
		}
	}
	t.Fatal("elections did not reach the sole working candidate in one pass")
}

func BenchmarkSmartCachedSelection(b *testing.B) {
	benchmarkSmartSelection(b, true)
}

func BenchmarkSmartColdSelection(b *testing.B) {
	benchmarkSmartSelection(b, false)
}

func benchmarkSmartSelection(b *testing.B, cached bool) {
	for _, size := range []int{50, 100, 2377} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			proxies := make([]C.Proxy, size)
			for i := range proxies {
				proxies[i] = smartUDPTestProxy{name: fmt.Sprint(i)}
			}
			s := smartUDPTestGroup(b, proxies...)
			metadata := auditMetadata()
			key := s.unwrapKey(metadata)
			if cached {
				s.store.StoreUnwrapResult(s.Name(), s.configName, key, proxies[size-1:])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.selectProxies(metadata, proxies)
			}
		})
	}
}

func TestSmartFloodScopeAndPassReset(t *testing.T) {
	first := smartUDPTestProxy{name: "first"}
	second := smartUDPTestProxy{name: "second"}
	s := smartUDPTestGroup(t, first, second)
	metadata := auditMetadata()
	metadata.DstIP = netip.MustParseAddr("192.0.2.1")
	key := s.floodKey(metadata)
	s.floodRetries.record(key, []C.Proxy{first})
	other := metadata.Clone()
	other.DstIP = netip.MustParseAddr("192.0.2.2")
	if s.floodRetries.lookup(s.floodKey(other)) != nil {
		t.Fatal("different destination IP inherited attempts")
	}
	attempts := s.floodRetries.lookup(key)
	if got := attempts.preferUntried([]C.Proxy{first, second}); got[0].Name() != second.Name() {
		t.Fatal("second exit did not get a turn")
	}
	s.floodRetries.record(key, []C.Proxy{second})
	if got := attempts.preferUntried([]C.Proxy{first, second}); got[0].Name() != first.Name() {
		t.Fatal("exhausted pass did not restore the initial order")
	}
}

func TestSmartMemberIndexTracksSnapshots(t *testing.T) {
	first := &smartUDPTestProxy{name: "same"}
	last := &smartUDPTestProxy{name: "same"}
	all := make([]C.Proxy, maxSelected)
	for i := range all {
		all[i] = smartUDPTestProxy{name: fmt.Sprint(i)}
	}
	all[0], all[len(all)-1] = first, last
	s := smartUDPTestGroup(t, all...)
	metadata := auditMetadata()
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(metadata), []C.Proxy{first})
	got, _, _ := s.selectProxies(metadata, all)
	if len(got) != 1 || got[0] != last {
		t.Fatalf("cached selection must retain last-match behavior: %v", got)
	}
	next := append([]C.Proxy(nil), all...)
	next[len(next)-1] = first
	got, _, _ = s.selectProxies(metadata, next)
	if len(got) != 1 || got[0] != first {
		t.Fatalf("same-name replacement did not reach cached selection: %v", got)
	}
}
