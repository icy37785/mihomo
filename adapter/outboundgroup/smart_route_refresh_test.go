package outboundgroup

import (
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestOrdinaryRouteRefresh(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "A"), "old", "", 10}
	b := adaptiveExit{contractEchoProxy(t, "B"), "old", "", 10}
	replacement := adaptiveExit{a.Proxy, "new", "", 10}
	s := newTCPContractGroup(t, a, b)
	m := auditMetadata()
	s.selectCandidates(m, []C.Proxy{a, b}, true)
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
	_, pin, _, _, _ := s.selectCandidates(m, []C.Proxy{a, b}, true)
	require.True(t, pin)
	_, pin, _, _, _ = s.selectCandidates(m, []C.Proxy{replacement, b}, true)
	require.False(t, pin)
	require.Equal(t, routeID(a), routeID(b))
	require.NotEqual(t, routeID(a), routeID(replacement))
	s.markNodeFailure(m, "old", true, true, blockCodeStalled, time.Minute)
	eligible := s.eligibleMembers(m, []C.Proxy{replacement, b}, false)
	require.Contains(t, eligible, "A")
	require.NotContains(t, eligible, "B")
}

func TestStreamShortVideoAndUDPProof(t *testing.T) {
	s := newTCPContractGroup(t, contractEchoProxy(t, "A"))
	now := time.Now()
	first := int64(342)
	d := &smartDelivery{started: now.Add(-time.Minute), stream: "googlevideo.com", EndpointID: "A", Network: "tcp", Outcome: "response", FirstResponseMS: &first}
	score := func(n C.NetWork) float64 { v, _ := s.streams().Get(streamKey{d.stream, "A", n}); return v.score(now) }
	for i, f := range [][2]int64{{6629038, 3430}, {20085560, 6221}, {5820794, 4579}, {15790390, 6012}} {
		d.Downloaded, d.LifetimeMS = f[0], f[1]
		s.streamResult(d, now)
		if i == 0 {
			require.Zero(t, score(C.TCP))
		}
	}
	require.Greater(t, score(C.TCP), 1.)
	require.Zero(t, d.SustainedRate)
	require.Zero(t, score(C.UDP))
	d.Network = "udp"
	d.Downloaded = 10931
	s.streamResult(d, now)
	weak := score(C.UDP)
	require.Positive(t, weak)
	d.Downloaded = 1 << 20
	s.streamResult(d, now)
	require.Greater(t, score(C.UDP), weak)
	require.Less(t, score(C.UDP), 1.)
	d.Outcome = "no_response"
	s.streamResult(d, now)
	require.Negative(t, score(C.UDP))
	require.Positive(t, score(C.TCP))
}

func TestSilentBurstDistinctRequests(t *testing.T) {
	now := time.Now()
	var q serviceQuality
	d := &smartDelivery{started: now.Add(-time.Second), Outcome: "no_response", RequestID: "a"}
	for i := 0; i < 10; i++ {
		require.Empty(t, q.observe(d, now))
	}
	for _, id := range []string{"b", "c"} {
		d.RequestID = id
		require.Empty(t, q.observe(d, now))
	}
	d.RequestID = "d"
	require.Equal(t, "silent_burst_avoid", q.observe(d, now))
	require.Equal(t, 1, q.samples)
	require.True(t, q.avoidUntil.After(now))
	require.False(t, q.avoidUntil.After(now.Add(20*time.Second)))
}

func TestShortVideoExcludesAmbiguousTransfers(t *testing.T) {
	s := newTCPContractGroup(t, contractEchoProxy(t, "A"))
	first := int64(342)
	now := time.Now()
	for _, outcome := range []string{"stale", "mixed_destinations", "unobserved", "response_then_error", "canceled", "response"} {
		for _, ms := range []int64{0, 341, 999, 10001, 3000} {
			d := &smartDelivery{started: now, stream: "googlevideo.com", EndpointID: "A", Network: "tcp", Outcome: outcome, FirstResponseMS: &first, Downloaded: 6629038, LifetimeMS: ms}
			s.streamResult(d, now)
			require.Equal(t, outcome == "response" && ms == 3000, d.ShortRate > 0)
		}
	}
}

func TestSilentBurstDivertsOnlyNewServiceDials(t *testing.T) {
	a, b := contractEchoProxy(t, "A"), contractEchoProxy(t, "B")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "service"
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all[:1])
	pin, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.NotEmpty(t, pin)
	now := time.Now()
	// Five overlapping requests to one target count once. Three other
	// targets still complete a four-target burst on the same service.
	for _, id := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9"} {
		if id >= "6" {
			m.ObservationHost = id + ".example.com"
		}
		d := &smartDelivery{Network: "tcp", EndpointID: "A", business: "service", RequestID: id, Outcome: "no_response", started: now.Add(-3 * time.Second), winner: pin, cacheKey: key}
		d.report(s, m)
		require.Equal(t, id == "8", d.CacheInvalidated)
	}
	requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, now.Add(time.Second)))
	requireDeliveryPaths(t, all[:1], s.deliveryCandidates(m, all, all[:1], now.Add(time.Second)))
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now.Add(16*time.Second)))
	m.SmartBusiness = "other"
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now.Add(time.Second)))
}
