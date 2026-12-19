package outboundgroup

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestSmartTunnelFreshRetry(t *testing.T) {
	var exits []C.Proxy
	var started sync.Map
	for i := 0; i < maxSelected+3; i++ {
		name := fmt.Sprint("exit", i)
		exits = append(exits, tcpContractExit(name, func(ctx context.Context, m *C.Metadata) (C.Conn, error) {
			if m.SmartAttempt == 1 {
				started.Store(name, true)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if _, old := started.Load(name); old {
				t.Errorf("retried stalled path %s", name)
			}
			return tcpContractConn("fresh"), nil
		}))
	}
	s := newTCPContractGroup(t, exits...)
	m := fallbackMetadata()
	m.SmartAttempt = 1
	m.SmartRequestID = "tunnel"
	ctx, cancel := context.WithTimeout(smartexternal.WithRequest(t.Context()), 1500*time.Millisecond)
	defer cancel()
	_, err := s.DialContext(ctx, m)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, ctx.Err(), "the tunnel needs time for a different route")
	m.SmartAttempt++
	conn, err := s.DialContext(ctx, m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "fresh")
}

func TestSmartServiceQualityIsolation(t *testing.T) {
	for _, tc := range []struct {
		outcome, action string
		count           int
	}{
		{"no_response", "silent_avoid", 3},
		{"response_then_error", "interrupted_avoid", 5},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
			all := []C.Proxy{a, b}
			s := newTCPContractGroup(t, all...)
			m := fallbackMetadata()
			m.SmartBusiness = "Telegram"
			now := time.Now()
			d := smartDelivery{business: m.SmartBusiness, EndpointID: "a", hop: "via", Outcome: tc.outcome, Network: "tcp"}
			for i := 0; i < tc.count; i++ {
				d.started = now
				d.RequestID = fmt.Sprint(i)
				now = now.Add(3 * time.Second)
				action := s.businessHealth().deliveryResult(&d, now)
				if i+1 < tc.count {
					require.Empty(t, action)
				} else {
					require.Equal(t, tc.action, action)
				}
				d.RequestID += "overlap"
				require.Empty(t, s.businessHealth().deliveryResult(&d, now))
			}
			requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, now))
			m.SmartBusiness = "Google"
			requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now))
			m.SmartBusiness = "Telegram"
			requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now.Add(time.Minute)))
		})
	}
}

func TestSmartBudgetPreservesLastViableRoute(t *testing.T) {
	a := tcpContractExit("a", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		select {
		case <-time.After(800 * time.Millisecond):
			return tcpContractConn("a"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	b := &fallbackProbe{Proxy: contractEchoProxy(t, "dead"), dead: true}
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	m.SmartAttempt = 1
	ctx, cancel := context.WithTimeout(smartexternal.WithRequest(t.Context()), 1200*time.Millisecond)
	defer cancel()
	conn, err := s.DialContext(ctx, m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "a")
	require.Zero(t, b.calls.Load())
}

func TestSmartQualityNormalTrafficAndExpiry(t *testing.T) {
	var q serviceQuality
	now := time.Now()
	for i := 0; i < 25; i++ {
		d := smartDelivery{started: now, Outcome: "response", RequestID: fmt.Sprint(i)}
		if i >= 20 {
			d.Outcome = "response_then_error"
		}
		now = now.Add(time.Second)
		require.Empty(t, q.observe(&d, now))
	}
	d := smartDelivery{started: now.Add(2 * time.Minute), Outcome: "no_response"}
	require.Empty(t, q.observe(&d, d.started.Add(3*time.Second)))
	require.Equal(t, 1, q.samples)
	require.Zero(t, q.interrupted)
}

func TestSmartCacheOnlyStartsNeededBackups(t *testing.T) {
	for _, secondFails := range []bool{false, true} {
		t.Run(fmt.Sprint(secondFails), func(t *testing.T) {
			first := tcpContractExit("first", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) { <-ctx.Done(); return nil, ctx.Err() })
			var backups atomic.Int32
			alternate := func(name string) C.Proxy {
				return tcpContractExit(name, func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
					if backups.Add(1) == 1 && secondFails {
						return nil, syscall.ECONNREFUSED
					}
					return tcpContractConn("ok"), nil
				})
			}
			s := newTCPContractGroup(t, first, alternate("b"), alternate("c"))
			m := fallbackMetadata()
			s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{first})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			conn, err := s.DialContext(ctx, m)
			require.NoError(t, err)
			requireTCPContractPayload(t, conn, "ok")
			if secondFails {
				require.EqualValues(t, 2, backups.Load())
			} else {
				require.EqualValues(t, 1, backups.Load())
			}
		})
	}
}

func TestSmartSingletonRetriesDoNotHideFreshRoute(t *testing.T) {
	a := tcpContractExit("a", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) { <-ctx.Done(); return nil, ctx.Err() })
	b := contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartAttempt = 1
	ctx, cancel := context.WithTimeout(smartexternal.WithRequest(t.Context()), 1200*time.Millisecond)
	defer cancel()
	stages := s.tcpDialStages(ctx, m, all[:1], false, false)
	require.Greater(t, len(stages), 1)
	result := s.raceTCPDial(ctx, m, all, all, all[:1], stages, false, &smartExternalChoice{})
	require.ErrorIs(t, result.err, errSmartRetryBudget)
	require.NoError(t, ctx.Err())
	m.SmartAttempt = 2
	requireDeliveryPaths(t, all[1:], s.retryPool(ctx, m, all))
}
