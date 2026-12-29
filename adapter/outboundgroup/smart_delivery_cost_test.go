package outboundgroup

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	quic "github.com/metacubex/quic-go"
	"github.com/stretchr/testify/require"
)

func TestDeliveryHandshakeTimeout(t *testing.T) {
	for _, tc := range []struct {
		err    error
		failed bool
	}{
		{fmt.Errorf("write: %w", &quic.IdleTimeoutError{}), true},
		{net.ErrClosed, false}, {context.Canceled, false},
	} {
		a, b := contractEchoProxy(t, "cached"), contractEchoProxy(t, "peer")
		s := newTCPContractGroup(t, a, b)
		m := fallbackMetadata()
		m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID
		s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), []C.Proxy{a})
		c, err := s.DialContext(t.Context(), m)
		require.NoError(t, err)
		defer c.Close()
		o, ok := N.FindUpstream[interface{ HandshakeFailed(*C.Metadata, error) }](c, nil)
		require.True(t, ok)
		o.HandshakeFailed(m, tc.err)
		w, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
		require.Equal(t, tc.failed, len(w) == 0, "error %v", tc.err)
		if tc.failed {
			require.Equal(t, "timeout", deliveryErrorClass(tc.err))
			next, err := s.DialContext(t.Context(), m)
			require.NoError(t, err)
			requireTCPContractPayload(t, next, "peer")
		}
	}
}

func TestDeliveryDialCost(t *testing.T) {
	a, b := contractEchoProxy(t, "slow"), contractEchoProxy(t, "fast")
	first := contractEchoProxy(t, "first")
	all := []C.Proxy{a, b, first}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	for _, p := range all[:2] {
		dial, elapsed := int64(540), int64(540)
		if p.Name() == b.Name() {
			dial, elapsed = 80, 940
		}
		for i := 0; i < 18; i++ {
			ms := int64(90)
			d := &smartDelivery{Network: "tcp", SelectionMS: elapsed, FirstResponseMS: &ms, Outcome: "response", started: time.Now()}
			c := s.wrapTCPConn(tcpContractConn(p.Name()), p, m, dial, nil, d)
			s.businessHealth().deliveryResult(d, time.Now())
			c.Close()
		}
	}
	preferred := s.planDelivery(t.Context(), m, all, all, a, true).preferred
	require.NotNil(t, preferred)
	require.Equal(t, "fast", preferred.Name())
	eligible := map[string]C.Proxy{"slow": a, "fast": b}
	got := s.distinctAlternates(t.Context(), m, all, all, first, &smartExternalChoice{}, eligible, all)
	requireDeliveryPaths(t, []C.Proxy{b, a}, got)
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, b, true).preferred)
}

func TestDeliveryTargetSilence(t *testing.T) {
	s := newTCPContractGroup(t)
	m := &C.Metadata{Host: "target.example", DstPort: 443, SmartBusiness: "web"}
	seq := 0
	send := func(id, via, host, out string) *smartDelivery {
		seq++
		m.Host = host
		d := &smartDelivery{Network: "tcp", EndpointID: id, Node: id, hop: via, business: "web", Outcome: out, started: time.Now(), RequestID: fmt.Sprint(seq)}
		if out == "response" {
			ms := int64(100)
			d.FirstResponseMS = &ms
		}
		d.report(s, m)
		return d
	}
	const target = "target.example"
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		for i := 0; i < 8; i++ {
			send(id, "", "ok.example", "response")
		}
	}
	for _, id := range []string{"a", "b", "c"} {
		miss := send(id, "shared", target, "no_response")
		require.NotEqual(t, "target_silence", miss.HealthAction)
		if id != "a" {
			require.Equal(t, "shared_path", miss.TargetEvidence)
		}
	}
	require.NotEqual(t, "target_silence", send("d", "next", target, "no_response").HealthAction)
	limited := send("e", "third", target, "no_response")
	require.Equal(t, "target_silence", limited.HealthAction)
	require.True(t, limited.SampleLimited)
	require.Equal(t, "confirmed", limited.TargetEvidence)
	require.False(t, send("a", "shared", "other.example", "no_response").SampleLimited)
	send("a", "shared", target, "response")
	require.False(t, send("a", "shared", target, "no_response").SampleLimited)
}

func TestDeliveryTargetSilenceWindow(t *testing.T) {
	h := newTCPContractGroup(t).businessHealth()
	m := &C.Metadata{Host: "target.example", DstPort: 443}
	now := time.Now()
	ms := int64(80)
	for _, id := range []string{"a", "b", "c"} {
		for i := 0; i < 4; i++ {
			h.deliveryResult(&smartDelivery{Network: "tcp", EndpointID: id, business: "web", Outcome: "response", FirstResponseMS: &ms, started: now}, now)
		}
	}
	miss := func(id, request string, age time.Duration) bool {
		return h.targetSilence(&smartDelivery{EndpointID: id, Node: id, RequestID: request, business: "web", Outcome: "no_response"}, m, now.Add(age))
	}
	require.False(t, miss("unknown", "0", 0))
	require.False(t, miss("a", "1", 0))
	require.False(t, miss("b", "1", 0))
	require.False(t, miss("c", "2", 0))
	require.True(t, miss("b", "3", time.Minute))
	h.targetSilence(&smartDelivery{Outcome: "response", business: "web", started: now}, m, now.Add(2*time.Minute))
	require.True(t, miss("c", "4", 9*time.Minute))
	require.False(t, miss("a", "5", 10*time.Minute))
}

func TestDeliverySpreadTail(t *testing.T) {
	a, b := contractEchoProxy(t, "primary"), contractEchoProxy(t, "bursty")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "web"
	for i := 0; i < 20; i++ {
		for _, p := range all {
			ms := int64(180)
			if p.Name() == b.Name() {
				ms = 60
				if i%5 == 0 {
					ms = 1200
				}
			}
			d := smartDelivery{Network: "tcp", EndpointID: routeID(p), business: "web", Outcome: "response", FirstResponseMS: &ms, started: time.Now()}
			s.businessHealth().deliveryResult(&d, time.Now())
		}
	}
	for i := 0; i <= pendingThreshold; i++ {
		ticket, p, _ := s.reserveDelivery(t.Context(), m, all, all, a)
		defer ticket.release()
		require.Nil(t, p, "do not offload to a peer with frequent one-second stalls")
	}
}

func TestDeliverySpreadThresholds(t *testing.T) {
	primary := deliveryEstimate{replies: 20, cost: 140}
	peer := deliveryEstimate{replies: 20, cost: 290}
	require.False(t, peer.canOffloadFrom(primary))
	peer.cost = 240
	require.True(t, peer.canOffloadFrom(primary))
	peer.slowRate = .1
	require.False(t, peer.canOffloadFrom(primary))
	primary.slowRate = .2
	require.True(t, peer.canOffloadFrom(primary))
}

func TestDeliveryLateCachedResponse(t *testing.T) {
	a, b := contractEchoProxy(t, "fast-dial"), contractEchoProxy(t, "peer")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "GitHub"
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all[:1])
	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	start := time.Now().Add(-time.Minute)
	for i := 0; i < 3; i++ {
		ms := int64(3900)
		d := &smartDelivery{business: businessScope(m), EndpointID: routeID(a), Network: "tcp", RequestID: fmt.Sprint(i), Outcome: "response", FirstResponseMS: &ms, started: start, Downloaded: 4096, winner: winner, cacheKey: key}
		s0 := start.Add(10 * time.Second)
		d.applyFeedback(s, m, s0)
		require.Equal(t, i == 2, d.CacheInvalidated)
		if i == 2 {
			require.Equal(t, "late_avoid", d.HealthAction)
		}
		start = s0.Add(time.Second)
	}
	requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, start))
	requireDeliveryPaths(t, all[:1], s.deliveryCandidates(m, all, all[:1], start))
	m.SmartBusiness = "Google"
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, start))
	m.SmartBusiness = "GitHub"
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, start.Add(time.Minute)))
}

func TestDeliveryLateBurstDoesNotEscalate(t *testing.T) {
	var q serviceQuality
	now := time.Now()
	ms := int64(9000)
	for i := 0; i < 6; i++ {
		d := &smartDelivery{Network: "tcp", Outcome: "response", FirstResponseMS: &ms, started: now, RequestID: fmt.Sprint(i)}
		require.Empty(t, q.observe(d, now.Add(10*time.Second)))
	}
}

func TestDeliveryLateBeforeClose(t *testing.T) {
	a, b := contractEchoProxy(t, "fast-dial"), contractEchoProxy(t, "peer")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all[:1])
	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	now := time.Now()
	for i := 0; i < 3; i++ {
		start := now.Add(time.Duration(i) * 12 * time.Second)
		d := &smartDelivery{business: businessScope(m), EndpointID: routeID(a), Network: "tcp", RequestID: fmt.Sprint(i), started: start, winner: winner, cacheKey: key, ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
		d.firstResponse(3900)
		o := smartDownloadObserver{group: s, proxy: a, delivery: d}
		info := &statistic.TrackerInfo{Start: start, Metadata: m}
		info.DownloadTotal.Store(4000)
		o.observe(adaptiveTracker{info: info}, start.Add(8*time.Second), false)
		o.observe(adaptiveTracker{info: info}, start.Add(9*time.Second), false)
		cached, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
		require.Equal(t, i == 2, len(cached) == 0)
	}
	requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, now.Add(35*time.Second)))
}

// Replay the 20:52:22 / 20:53:27 / 20:53:34 cluster across a window reset.
func TestDeliverySevereReadmission(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "GitHub"
	now := time.Now()
	record := func(p C.Proxy, offset int, ms int64, id string) string {
		start := now.Add(time.Duration(offset) * time.Second)
		d := smartDelivery{Network: "tcp", business: m.SmartBusiness, EndpointID: routeID(p), RequestID: id, Outcome: "response", FirstResponseMS: &ms, Downloaded: 5519, started: start}
		return s.businessHealth().deliveryResult(&d, start.Add(time.Duration(ms)*time.Millisecond))
	}
	for i := 0; i < 12; i++ {
		record(b, i-30, 322, fmt.Sprint(i))
	}
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
	require.Equal(t, b.Name(), s.planDelivery(t.Context(), m, all, all, a, false).preferred.Name())
	record(a, -200, 100, "old")
	require.Empty(t, record(a, -130, 5245, "first"))
	require.Empty(t, record(a, -129, 5500, "overlap"))
	require.Empty(t, record(a, -100, 5200, "first"))
	require.Equal(t, "late_avoid", record(a, -65, 5573, "second"))
	requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, now.Add(-58*time.Second)))
	require.Empty(t, record(a, -58, 5118, "third"))
	plan := s.planDelivery(t.Context(), m, all, all, a, true)
	require.True(t, plan.probation)
	require.Equal(t, b.Name(), plan.preferred.Name())
	requireDeliveryPaths(t, all, plan.candidates(all))
	require.Empty(t, record(a, -30, 200, "old-flow"))
	require.Equal(t, "late_recovered", record(a, -2, 210, "fresh"))
	require.False(t, s.planDelivery(t.Context(), m, all, all, a, true).probation)
}
func TestDeliveryModerateStalls(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "GitHub"
	now := time.Now().Truncate(deliveryInterval).Add(-time.Minute)
	for i := 0; i < 12; i++ {
		for _, p := range all {
			ms := int64(200)
			if p.Name() == a.Name() {
				if i >= 6 {
					continue
				}
				if i%2 == 0 {
					ms = 1400
				}
			}
			start := now.Add(time.Duration(i) * 2 * time.Second)
			d := smartDelivery{Network: "tcp", business: m.SmartBusiness, EndpointID: routeID(p), RequestID: fmt.Sprint(i), Outcome: "response", FirstResponseMS: &ms, Downloaded: 4096, started: start}
			s.businessHealth().deliveryResult(&d, start.Add(time.Duration(ms)*time.Millisecond))
		}
	}
	plan := s.planDelivery(t.Context(), m, all, all, a, true)
	require.Equal(t, b.Name(), plan.preferred.Name())
	requireDeliveryPaths(t, all[1:], plan.candidates(all))
	m.SmartAttempt = 2
	requireDeliveryPaths(t, all, s.planDelivery(t.Context(), m, all, all, a, true).candidates(all))
}

func TestModerateStallsCoalesceOverlap(t *testing.T) {
	var h serviceHistory
	start := time.Now()
	ms := int64(1400)
	for i := 0; i < 8; i++ {
		d := smartDelivery{Outcome: "response", FirstResponseMS: &ms, started: start, RequestID: fmt.Sprint(i)}
		h.observe(&d, start.Add(2*time.Second))
	}
	e := h.estimate(start.Add(3 * time.Second))
	require.False(t, e.stalling())
	require.Equal(t, 1, e.independent)
}

func TestDeliveryTemporaryReplacement(t *testing.T) {
	a, b, c := contractEchoProxy(t, "cached"), contractEchoProxy(t, "unknown"), contractEchoProxy(t, "proven")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "GitHub"
	key := s.unwrapKey(m)
	_, _, _, _, before := s.selectCandidates(m, all, true)
	require.Equal(t, cacheMiss, before.cacheReason)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all[:2])
	s.store.UpdateHostStatus(s.Name(), s.configName, m.SmartTarget, m, a.Name(), 1, 5, true, true, 1, time.Minute)
	_, _, keep, _, selection := s.selectCandidates(m, all, true)
	require.True(t, keep)
	require.Equal(t, cacheTargetSkip, selection.cacheReason)
	now := time.Now()
	for i := 0; i < 16; i++ {
		for _, p := range []C.Proxy{a, c} {
			ms := int64(300)
			if p.Name() == a.Name() {
				ms = 50
			}
			d := smartDelivery{Network: "tcp", Outcome: "response", business: m.SmartBusiness, EndpointID: routeID(p), FirstResponseMS: &ms, started: now.Add(-time.Second)}
			s.businessHealth().deliveryResult(&d, now)
		}
	}
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "proven")
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.Equal(t, []string{"cached", "unknown"}, current)
}

func TestDeliveryReplacementExcludesAliases(t *testing.T) {
	a := adaptiveExit{contractEchoProxy(t, "cached"), "same", "", 10}
	alias := adaptiveExit{contractEchoProxy(t, "alias"), "same", "", 11}
	peer := contractEchoProxy(t, "peer")
	all := []C.Proxy{a, alias, peer}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	for _, selected := range [][]C.Proxy{all[1:2], all[1:]} {
		ranked, pool, ok := s.replacementCandidates(m, all, selected, all, a.Name())
		require.True(t, ok)
		requireDeliveryPaths(t, all[2:], ranked)
		requireDeliveryPaths(t, all[2:], pool)
	}
	ranked, _, ok := s.replacementCandidates(m, all, all[1:2], all[:2], a.Name())
	require.False(t, ok)
	requireDeliveryPaths(t, all[1:2], ranked)
}

func TestDeliveryRelativePeer(t *testing.T) {
	a, b, c := contractEchoProxy(t, "congested"), contractEchoProxy(t, "relative"), contractEchoProxy(t, "stable")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "AI"
	start := time.Now().Truncate(deliveryInterval).Add(-time.Minute)
	record := func(p C.Proxy, count int, ms int64) {
		for i := 0; i < count; i++ {
			at := start.Add(time.Duration(i) * 2 * time.Second)
			d := smartDelivery{Network: "tcp", business: "AI", EndpointID: routeID(p), Outcome: "response", FirstResponseMS: &ms, RequestID: fmt.Sprintf("%s-%d", p.Name(), i), started: at}
			s.businessHealth().deliveryResult(&d, at.Add(time.Duration(ms)*time.Millisecond))
		}
	}
	record(a, 8, 1320)
	record(b, 6, 690)
	plan := s.planDelivery(t.Context(), m, all, all, a, true)
	require.NotNil(t, plan.preferred)
	require.Equal(t, "relative", plan.preferred.Name())
	requireDeliveryPaths(t, all, plan.candidates(all))
	record(c, 16, 405)
	plan = s.planDelivery(t.Context(), m, all, all, a, true)
	require.Equal(t, "stable", plan.preferred.Name())
	m.SmartAttempt = 2
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
	m.SmartAttempt = 1
	m.Host = "r1.googlevideo.com"
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
}

func TestDeliveryConcurrentSlowPaths(t *testing.T) {
	for _, tc := range []struct{ hop, service, want string }{
		{"independent", "AI", "late_shared"},
		{"shared", "AI", "late_avoid"},
		{"independent", "GitHub", "late_avoid"},
	} {
		h := new(smartDialHealth)
		start := time.Now()
		late := func(id, hop, service string, offset int) string {
			ms := int64(5300)
			at := start.Add(time.Duration(offset) * time.Second)
			d := smartDelivery{Network: "tcp", business: service, EndpointID: id, hop: hop, RequestID: fmt.Sprint(offset), Outcome: "response", FirstResponseMS: &ms, started: at, Downloaded: 5000}
			return h.deliveryResult(&d, at.Add(6*time.Second))
		}
		require.Empty(t, late("a", "shared", "AI", 0))
		require.Empty(t, late("b", tc.hop, tc.service, 7))
		require.Equal(t, tc.want, late("a", "shared", "AI", 14))
		if tc.want == "late_shared" {
			require.Equal(t, "late_avoid", late("a", "shared", "AI", 60))
		}
	}
}

func TestDeliveryReserveTrialBounded(t *testing.T) {
	a, b, c, d := contractEchoProxy(t, "primary"), contractEchoProxy(t, "first"), contractEchoProxy(t, "second"), contractEchoProxy(t, "trial")
	all := []C.Proxy{a, b, c, d}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "AI"
	now := time.Now()
	ms := int64(1300)
	for i := 0; i < 5; i++ {
		at := now.Add(time.Duration(i-5) * 3 * time.Second)
		sample := smartDelivery{Network: "tcp", business: "AI", EndpointID: routeID(a), started: at, Outcome: "response", FirstResponseMS: &ms, RequestID: fmt.Sprint(i)}
		s.businessHealth().deliveryResult(&sample, at.Add(2*time.Second))
	}
	eligible := map[string]C.Proxy{b.Name(): b, c.Name(): c, d.Name(): d}
	choose := func() []C.Proxy {
		return s.distinctAlternates(t.Context(), m, all, all, a, &smartExternalChoice{}, eligible, all)
	}
	m.SmartAttempt = 2
	requireDeliveryPaths(t, []C.Proxy{b, c}, choose())
	m.SmartAttempt = 1
	requireDeliveryPaths(t, []C.Proxy{b, d}, choose())
	requireDeliveryPaths(t, []C.Proxy{b, c}, choose())
}

func TestDeliveryDegradedNativeWithoutHistory(t *testing.T) {
	a, b := contractEchoProxy(t, "degraded"), contractEchoProxy(t, "fresh")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "AI"
	now := time.Now()
	ms := int64(1350)
	for i := 0; i < 8; i++ {
		at := now.Add(time.Duration(i-8) * 3 * time.Second)
		d := smartDelivery{Network: "tcp", business: "AI", EndpointID: routeID(a), started: at, Outcome: "response", FirstResponseMS: &ms, RequestID: fmt.Sprint(i)}
		s.businessHealth().deliveryResult(&d, at.Add(2*time.Second))
	}
	m.SmartAttempt = 2
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
	m.SmartAttempt = 1
	m.Host = "r1.googlevideo.com"
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
	m.Host = "backup.example.com"
	ctx := t.Context()
	results := make(chan deliveryPlan, 16)
	for i := 0; i < cap(results); i++ {
		go func() { results <- s.planDelivery(ctx, m.Clone(), all, all, a, true) }()
	}
	trials := 0
	for i := 0; i < cap(results); i++ {
		plan := <-results
		if plan.preferred != nil {
			require.True(t, plan.trial)
			require.Equal(t, b.Name(), plan.preferred.Name())
			trials++
		}
	}
	require.Equal(t, 1, trials)
	// Once there are three clean replies, an overlapping request can
	// offload without spending another trial or waiting for eight peers.
	ms = 180
	for i := 0; i < 3; i++ {
		d := smartDelivery{Network: "tcp", business: "AI", EndpointID: routeID(b), started: now, Outcome: "response", FirstResponseMS: &ms}
		s.businessHealth().deliveryResult(&d, now)
	}
	first, peer, _ := s.reserveDelivery(ctx, m, all, all, a)
	defer first.release()
	require.Nil(t, peer)
	second, peer, _ := s.reserveDelivery(ctx, m, all, all, a)
	defer second.release()
	require.NotNil(t, peer)
	require.Equal(t, b.Name(), peer.Name())
}

func TestDeliveryTrialTemporaryDial(t *testing.T) {
	cached := contractEchoProxy(t, "cached")
	a := adaptiveExit{contractEchoProxy(t, "degraded"), "a", "via", 12}
	shared := adaptiveExit{contractEchoProxy(t, "shared"), "shared", "via", 8}
	b := adaptiveExit{contractEchoProxy(t, "fresh"), "b", "other", 120}
	all := []C.Proxy{cached, a, shared, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "AI"
	m.SmartAttempt = 1
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all[:2])
	s.store.UpdateHostStatus(s.Name(), s.configName, m.SmartTarget, m, cached.Name(), 1, 5, true, true, 1, time.Minute)
	now := time.Now()
	ms := int64(1350)
	for i := 0; i < 4; i++ {
		at := now.Add(time.Duration(i-4) * 3 * time.Second)
		d := smartDelivery{Network: "tcp", business: "AI", EndpointID: routeID(a), started: at, Outcome: "response", FirstResponseMS: &ms, RequestID: fmt.Sprint(i)}
		s.businessHealth().deliveryResult(&d, at.Add(2*time.Second))
	}
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, b.Name())
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.Equal(t, []string{"cached", "degraded"}, current)
	require.Nil(t, s.planDelivery(t.Context(), m, all, all[1:], a, false).preferred)
}
