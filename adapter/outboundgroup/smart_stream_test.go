package outboundgroup

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

func TestSmartSoftPinStagger(t *testing.T) {
	a := contractEchoProxy(t, "a")
	b := tcpContractExit("b", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) { <-ctx.Done(); return nil, ctx.Err() })
	c := contractEchoProxy(t, "c")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all)
	s.store.UpdateHostStatus(s.Name(), s.configName, m.SmartTarget, m, a.Name(), 1, 5, true, true, 1, time.Minute)
	selected, pinned, keep, _, _ := s.selectCandidates(m, all, true)
	require.True(t, pinned && keep)
	requireDeliveryPaths(t, all[1:], selected)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	conn, err := s.DialContext(ctx, m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "c")
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.Equal(t, []string{"a", "b", "c"}, current)
}
func TestSmartCrossServiceDownloadCooldown(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	m.SmartBusiness = "Video"
	base := time.Now()
	for i, biz := range []string{"files", "files", "other", "other"} {
		now := base.Add(time.Duration(i) * time.Minute)
		d := smartDelivery{Network: "tcp", EndpointID: "a", business: biz, started: now.Add(-20 * time.Second), Outcome: "response_then_error", ErrorClass: "reset", Downloaded: 15 << 20}
		action := s.businessHealth().deliveryResult(&d, now)
		if i == 1 {
			requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, now))
		}
		if i == 3 {
			require.Equal(t, "download_route_avoid", action)
		}
	}
	requireDeliveryPaths(t, all[1:], s.deliveryCandidates(m, all, all, base.Add(4*time.Minute)))
	requireDeliveryPaths(t, all[:1], s.deliveryCandidates(m, all, all[:1], base.Add(4*time.Minute)))
	m.Host = "page.example.org"
	requireDeliveryPaths(t, all, s.deliveryCandidates(m, all, all, base.Add(4*time.Minute)))
}

func TestSmartSilentVideoUDP(t *testing.T) {
	a := smartUDPTestProxy{name: "a", udp: true}
	b := smartUDPTestProxy{name: "b", udp: true}
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "YouTube"
	m.Host = "r1.googlevideo.com"
	m.NetWork = C.UDP
	key := s.unwrapKey(m)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, all[:1])
	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	d := &smartDelivery{Network: "udp", EndpointID: "a", Node: "a", stream: streamScope(m), winner: winner, cacheKey: key, ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
	o := smartDownloadObserver{delivery: d, group: s, proxy: a}
	now := time.Now()
	info := &statistic.TrackerInfo{Metadata: m, Start: now}
	info.UploadTotal.Store(1250)
	o.observe(adaptiveTracker{info: info}, now.Add(time.Second), false)
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(time.Second)))
	info.UploadTotal.Store(3750)
	o.observe(adaptiveTracker{info: info}, now.Add(3*time.Second), false)
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.Empty(t, current)
	requireDeliveryPaths(t, all[1:], s.streamCandidates(m, all, all, now.Add(4*time.Second)))
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(124*time.Second)))
	m.NetWork = C.TCP
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(4*time.Second)))
}
func TestSmartVideoWindows(t *testing.T) {
	var q streamSample
	now := time.Now()
	for i := 0; i < 3; i++ {
		require.Empty(t, q.observe(false, now, 1, 1<<20, 64000, false, 0))
		require.Empty(t, q.observe(false, now, 1, 1<<20, 0, true, 0))
	}
	require.Empty(t, q.observe(false, now, 1, 1<<20, 64000, false, 0))
	require.Empty(t, q.observe(false, now, 1, 1<<20, 64000, false, 0))
	require.Equal(t, "media_slow", q.observe(false, now, 1, 1<<20, 64000, false, 0))
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "r1.googlevideo.com"
	info := &statistic.TrackerInfo{Metadata: m, Start: now}
	o := smartDownloadObserver{delivery: &smartDelivery{Network: "tcp", stream: streamScope(m), EndpointID: "b", ConfigurationID: smartexternal.Default.Identity().ConfigurationID}, group: s, proxy: b}
	for i := 1; i <= 6; i++ {
		info.DownloadTotal.Store(int64(i) << 20)
		o.observe(adaptiveTracker{info: info}, now.Add(time.Duration(i)*time.Second), false)
	}
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), all[:1])
	picks, pinned, _, _, _ := s.dialCandidates(t.Context(), m, all, true)
	require.False(t, pinned)
	requireDeliveryPaths(t, []C.Proxy{b, a}, picks)
	m.Host = "unrelated.example.com"
	_, changed := s.preferStream(m, all, all[:1], false)
	require.False(t, changed)
}

func TestSmartProgressiveTransferTrial(t *testing.T) {
	var q downloadHealth
	now := time.Now()
	for _, duration := range []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute, 30 * time.Minute} {
		q.cool(19<<20, now)
		require.Equal(t, duration, q.until.Sub(now))
		require.True(t, q.probation(q.until.Add(time.Minute)))
		now = q.until.Add(time.Minute)
	}
	require.Equal(t, "download_recovered", q.observe(&smartDelivery{started: now, Outcome: "response", Downloaded: 21 << 20}, now.Add(time.Second)))
	require.Zero(t, q.level)
}
func TestSmartBulkPrefersProvenTransfer(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "files"
	record := func(id string, size int64, outcome string) {
		s.businessHealth().deliveryResult(&smartDelivery{Network: "tcp", business: "files", EndpointID: id, started: time.Now(), Outcome: outcome, Downloaded: size, ErrorClass: "reset"}, time.Now())
	}
	record("a", 1<<20, "response")
	record("b", 9<<20, "response")
	require.Equal(t, "b", s.planDelivery(t.Context(), m, all, all, a, true).preferred.Name())
	record("b", 10<<20, "response_then_error")
	require.Nil(t, s.planDelivery(t.Context(), m, all, all, a, true).preferred)
}
