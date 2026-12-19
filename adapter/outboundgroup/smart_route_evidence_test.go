package outboundgroup

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

func TestRouteEvidenceAliasAndBackup(t *testing.T) {
	var calls atomic.Int32
	a := adaptiveExit{tcpContractExit("primary", func(context.Context, *C.Metadata) (C.Conn, error) { return nil, errors.New("failed") }), "same", "", 10}
	alias := adaptiveExit{tcpContractExit("alias", func(context.Context, *C.Metadata) (C.Conn, error) { calls.Add(1); return tcpContractConn("alias"), nil }), "same", "", 20}
	b := adaptiveExit{contractEchoProxy(t, "backup"), "other", "", 200}
	main, full := fallbackPair(t, []C.Proxy{a, alias}, []C.Proxy{a, alias, b})
	main.adaptive = newAdaptivePool(3)
	full.adaptive = newAdaptivePool(10)
	main.linkAdaptiveBackup()
	require.Same(t, main.adaptive.routeEvidence, full.adaptive.routeEvidence)
	m := fallbackMetadata()
	_, pool := main.dialMembers(t.Context(), m, false, false)
	require.Len(t, pool, 1)
	choice := main.externalChoice(t.Context(), m, pool, pool, false, false)
	require.Equal(t, []string{"same"}, choice.selection.Comparison.CandidateEndpointIDs)
	conn, err := main.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "backup")
	require.Zero(t, calls.Load())
	now := time.Now()
	main.businessHealth().record(nil, a, now, false)
	full.businessHealth().record(nil, alias, now.Add(time.Millisecond), false)
	require.True(t, full.businessHealth().delayed(nil, alias, now))
	require.True(t, main.businessHealth().delayed(nil, a, now))
	require.False(t, main.businessHealth().delayed(nil, b, now))
}

func TestRouteFailureBudgetAndHop(t *testing.T) {
	a := newAdaptivePool(3)
	m := fallbackMetadata()
	m.SrcIP = netip.MustParseAddr("192.0.2.8")
	now := time.Now()
	for _, host := range []string{"a", "b", "c", "d", "e", "f"} {
		m.Host = host + ".example"
		require.True(t, a.admit(m, "delivery", now))
	}
	require.True(t, a.admitRoute(m, "delivery_failure", "A", now))
	require.False(t, a.admitRoute(m, "delivery_failure", "A", now))
	require.True(t, a.admitRoute(m, "delivery_failure", "B", now))
	d := &smartDelivery{EndpointID: "A", Network: "tcp", hop: "via", Outcome: "no_response"}
	a.noteIncident(d, now)
	a.noteIncident(d, now.Add(time.Second))
	require.True(t, a.impaired("A", "via", "tcp", now.Add(2*time.Second)))
	require.False(t, a.impaired("B", "via", "tcp", now.Add(2*time.Second)))
	d.EndpointID = "B"
	a.noteIncident(d, now.Add(3*time.Second))
	require.True(t, a.impaired("C", "via", "tcp", now.Add(4*time.Second)))
	require.False(t, a.impaired("C", "via", "udp", now.Add(4*time.Second)))
	require.False(t, a.impaired("C", "via", "tcp", now.Add(64*time.Second)))
}

func TestRouteDeferredHandshakeFailure(t *testing.T) {
	p := adaptiveExit{contractEchoProxy(t, "A"), "id", "via", 40}
	s := newTCPContractGroup(t, p)
	s.adaptive = newAdaptivePool(1)
	m := fallbackMetadata()
	m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	defer conn.Close()
	observer, ok := N.FindUpstream[interface{ HandshakeFailed(*C.Metadata, error) }](conn, nil)
	require.True(t, ok)
	observer.HandshakeFailed(m, errors.New("early write failed"))
	observer.HandshakeFailed(m, errors.New("duplicate"))
	r, ok := s.adaptive.quality.Get(qualityKey{"id", "", "tcp", smartRequestPurpose(m)})
	require.True(t, ok)
	require.EqualValues(t, 1, r.Errors)
	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
	require.Empty(t, winner)
}

func TestOrdinarySmartHandshakeDropsWinner(t *testing.T) {
	a, b := contractEchoProxy(t, "bad"), contractEchoProxy(t, "good")
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	defer conn.Close()
	observer, ok := N.FindUpstream[interface{ HandshakeFailed(*C.Metadata, error) }](conn, nil)
	require.True(t, ok)
	observer.HandshakeFailed(m, errors.New("failed handshake"))
	w, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
	require.Empty(t, w)
	next, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, next, "good")
}

func TestDeliveryHealthScopesAndTrials(t *testing.T) {
	a := cachedHopProxy{contractEchoProxy(t, "a"), "via"}
	b := cachedHopProxy{contractEchoProxy(t, "b"), "via"}
	c := contractEchoProxy(t, "c")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "Telegram"
	now := time.Now()
	after := func(i int) time.Time { return now.Add(time.Duration(i) * time.Second) }
	candidates := func(i int) []C.Proxy { return s.deliveryCandidates(m, all, all, after(i)) }
	d := smartDelivery{business: m.SmartBusiness, EndpointID: "a", hop: "via", Outcome: "transport_error", RequestID: "1", started: after(-1)}
	record := func(i int) string { return s.businessHealth().deliveryResult(&d, after(i)) }
	require.Equal(t, "service_avoid", record(0))
	requireDeliveryPaths(t, all[1:], candidates(1))
	d.started = after(1)
	require.Empty(t, record(2), "retry of same request")
	d.RequestID = "2"
	d.started = after(-1)
	require.Empty(t, record(3), "overlapping failure")
	requireDeliveryPaths(t, all, candidates(11))
	d.started = after(11)
	require.Equal(t, "service_cooldown", record(12))
	requireDeliveryPaths(t, all[1:], candidates(14))
	m.SmartBusiness = "Google"
	requireDeliveryPaths(t, all, candidates(15))
	d.business = m.SmartBusiness
	d.started = after(15)
	d.RequestID = "3"
	require.Equal(t, "route_cooldown", record(16))
	m.SmartBusiness = "Other"
	requireDeliveryPaths(t, all[1:], candidates(17))
	d.EndpointID = "b"
	d.started = after(17)
	d.RequestID = "4"
	require.Equal(t, "hop_cooldown", record(18))
	requireDeliveryPaths(t, all[2:], candidates(19))
	requireDeliveryPaths(t, []C.Proxy{a, c}, candidates(79))
	requireDeliveryPaths(t, all[2:], candidates(80))
	d.EndpointID = "a"
	d.Outcome = "response"
	d.started = after(79)
	d.RequestID = "5"
	require.Empty(t, record(80))
	requireDeliveryPaths(t, []C.Proxy{a, c}, candidates(90))
	d.started = after(90)
	d.RequestID = "6"
	require.Equal(t, "recovered", record(91))
	requireDeliveryPaths(t, all, candidates(92))
	requireDeliveryPaths(t, all[1:], candidates(93))
	requireDeliveryPaths(t, all, candidates(94))
	requireDeliveryPaths(t, all, candidates(122))
	requireDeliveryPaths(t, all, candidates(123))
}

func TestDeliveryErrorCacheCASAndCooldown(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	k := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, k, []C.Proxy{a})
	old, _ := s.store.GetUnwrapResult(s.Name(), s.configName, k)
	require.NotNil(t, s.store.PublishRouteWinner(s.Name(), s.configName, k, old, b.Name(), "", time.Time{}, nil))
	d := smartDelivery{business: businessScope(m), EndpointID: "a", Network: "tcp", winner: old, cacheKey: k, started: time.Now(), Outcome: "transport_error"}
	d.report(s, m)
	require.False(t, d.CacheInvalidated)
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, k)
	require.Equal(t, []string{"b"}, current)
	d.started = time.Now()
	d.report(s, m)
	require.Equal(t, "service_cooldown", d.HealthAction)
	now := time.Now().Add(61 * time.Second)
	all := []C.Proxy{a, b}
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now))
	d.started = now
	require.Equal(t, "service_cooldown", s.businessHealth().deliveryResult(&d, now.Add(time.Second)))
	requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, now.Add(2*time.Minute)))
	requireDeliveryPaths(t, all[:1], s.deliveryCandidates(m, all, all[:1], now.Add(2*time.Minute)))
	m.Type = C.INNER
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now.Add(2*time.Minute)))
}

func requireDeliveryPaths(t *testing.T, expected, got []C.Proxy) {
	t.Helper()
	require.Len(t, got, len(expected))
	for i, p := range expected {
		require.Equal(t, p.Name(), got[i].Name())
	}
}

type failedStream struct{ C.Conn }

func (failedStream) Read([]byte) (int, error) { return 0, syscall.ECONNRESET }

func TestOrdinarySmartTransportErrorUnpins(t *testing.T) {
	bad := tcpContractExit("reset", func(context.Context, *C.Metadata) (C.Conn, error) { return failedStream{tcpContractConn("reset")}, nil })
	good := contractEchoProxy(t, "good")
	s := newTCPContractGroup(t, bad, good)
	m := fallbackMetadata()
	m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{bad})
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 1, 0, true)
	_, err = tracker.Read(make([]byte, 1))
	require.ErrorIs(t, err, syscall.ECONNRESET)
	tracker.Close()
	w, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
	require.Empty(t, w)
	next, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, next, "good")
}
