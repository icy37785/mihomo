package outboundgroup

import (
	"context"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestSmartRescueStalledSingleton(t *testing.T) {
	a := tcpContractExit("stalled", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) { <-ctx.Done(); return nil, ctx.Err() })
	b := &smartRecoveryTestProxy{smartTCPTestProxy: tcpContractExit("revived", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("revived"), nil })}
	s := newTCPContractGroup(t, a, b)
	s.testUrl, s.testTimeout = "http://health.example/", 200
	defer s.waitForHealthRecovery()
	m := fallbackMetadata()
	m.SmartAttempt = 1
	ctx, cancel := context.WithTimeout(t.Context(), 1600*time.Millisecond)
	defer cancel()
	conn, err := s.DialContext(ctx, m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "revived")
	require.EqualValues(t, 1, b.checks.Load())
}

func TestSmartReserveSkipsAliases(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "a"), "same", "", 10}
	alias := adaptiveExit{contractEchoProxy(t, "alias"), "same", "", 12}
	b := adaptiveExit{contractEchoProxy(t, "b"), "other", "", 17}
	all := []C.Proxy{a, alias, b}
	s := newTCPContractGroup(t, all...)
	requireDeliveryPaths(t, all[2:], s.cachedAlternates(t.Context(), fallbackMetadata(), all, all, a, &smartExternalChoice{}))
}

func TestSmartReserveStrictEligibility(t *testing.T) {
	a, b, c := contractEchoProxy(t, "a"), contractEchoProxy(t, "b"), contractEchoProxy(t, "c")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	choice := &smartExternalChoice{audit: map[string]int{}}
	got := s.distinctAlternates(t.Context(), m, all, all, a, choice, map[string]C.Proxy{"b": b}, []C.Proxy{a, c})
	requireDeliveryPaths(t, []C.Proxy{b}, got)
	require.Equal(t, 1, choice.audit["rescued"])
}

func TestSmartServiceHistory(t *testing.T) {
	a, b, c := contractEchoProxy(t, "a"), contractEchoProxy(t, "b"), contractEchoProxy(t, "c")
	all := []C.Proxy{a, c, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "Telegram"
	now := time.Now().Add(-10 * time.Minute)
	for i := 0; i < 20; i++ {
		now = now.Add(20 * time.Second)
		for _, p := range []C.Proxy{a, b} {
			d := smartDelivery{Network: "tcp", business: m.SmartBusiness, EndpointID: routeID(p), Outcome: "response", started: now.Add(-time.Second)}
			if p.Name() == "a" && i%7 == 0 {
				d.Outcome = "no_response"
			}
			s.businessHealth().deliveryResult(&d, now)
		}
	}
	require.Nil(t, s.planDelivery(t.Context(), m, all, all[:2], a, true).preferred)
	require.Equal(t, "b", s.planDelivery(t.Context(), m, all, all, a, true).preferred.Name())
	m.SmartBusiness = "Google"
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
	var h serviceHistory
	h.observe(&smartDelivery{Outcome: "response"}, now)
	require.Zero(t, h.estimate(now.Add(31*time.Minute)).samples)
	for _, d := range []*smartDelivery{{Downloaded: 256 << 10}, {LifetimeMS: 30000, Downloaded: 16 << 10}} {
		d.Outcome = "response_then_error"
		h.observe(d, now)
		require.Equal(t, 1, h.estimate(now).samples)
		require.Equal(t, "response_then_error", d.Outcome)
	}
}

func TestSmartConnectWindow(t *testing.T) {
	a := contractEchoProxy(t, "a")
	s := newTCPContractGroup(t, a)
	m := fallbackMetadata()
	cold := s.hedgeDelay(m, a)
	for i := 1; i <= 7; i++ {
		s.noteConnect(a, int64(i*80))
	}
	require.Equal(t, cold, s.hedgeDelay(m, a))
	s.noteConnect(a, 900)
	require.Equal(t, 610*time.Millisecond, s.hedgeDelay(m, a))
	for _, ms := range []int64{900, 1} {
		for i := 0; i < 24; i++ {
			s.noteConnect(a, ms)
		}
		require.Equal(t, map[int64]time.Duration{900: 750 * time.Millisecond, 1: 100 * time.Millisecond}[ms], s.hedgeDelay(m, a))
	}
}

func TestSmartPersistentSilenceRequiresProvenPeer(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "Telegram"
	start := time.Now().Truncate(deliveryInterval).Add(-deliveryInterval)
	record := func(p C.Proxy, n int, outcome string) {
		at := start.Add(time.Duration(n) * 500 * time.Millisecond)
		d := smartDelivery{Network: "tcp", business: m.SmartBusiness, EndpointID: routeID(p), Outcome: outcome, started: at.Add(-100 * time.Millisecond)}
		s.businessHealth().deliveryResult(&d, at)
	}
	for i := 0; i < 200; i++ {
		outcome := "response"
		if i%50 == 0 {
			outcome = "no_response"
		}
		record(a, i, outcome)
		if i < 63 {
			record(b, i, "response")
		}
	}
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
	record(b, 63, "response")
	require.Equal(t, "b", s.planDelivery(t.Context(), m, all, all, a, true).preferred.Name())
}

func TestSmartOrdinaryRaceDistinctRoutes(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "a"), "same", "", 10}
	alias := adaptiveExit{contractEchoProxy(t, "alias"), "same", "", 12}
	b := adaptiveExit{contractEchoProxy(t, "b"), "other", "", 17}
	all := []C.Proxy{a, alias, b}
	s := newTCPContractGroup(t, all...)
	ids := s.routes(all).ids
	requireDeliveryPaths(t, []C.Proxy{a, b}, distinctTCPRoutes(ids, all))
	requireDeliveryPaths(t, []C.Proxy{alias}, distinctTCPRoutes(ids, []C.Proxy{alias, a}))
	requireDeliveryPaths(t, []C.Proxy{a, alias, b}, all)
}
