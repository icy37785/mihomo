package outboundgroup

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

func TestStreamOnceAndRecovery(t *testing.T) {
	var q streamSample
	now := time.Now()
	window := func(rate float64) string { return q.observe(false, now, 100, 10<<20, rate, false) }
	require.Empty(t, window(450<<10))
	require.Equal(t, "media_fast", window(450<<10))
	q.observe(false, now, 100, 10<<20, 0, true)
	require.Empty(t, window(450<<10))
	require.Empty(t, window(450<<10), "the same transfer is not a new success")
	for i := 0; i < 7; i++ {
		require.Empty(t, window(100<<10))
	}
	require.Equal(t, "media_slow", window(100<<10))
	require.Empty(t, window(450<<10))
	require.Equal(t, "media_recovered", window(450<<10))
}

func TestStreamResetRevokesLiveSpeed(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	now := time.Now()
	info := &statistic.TrackerInfo{Metadata: m, Start: now}
	d := &smartDelivery{FlowID: "f", Network: "tcp", stream: streamScope(m), EndpointID: "b", ConfigurationID: smartexternal.Default.Identity().ConfigurationID, started: now}
	o := smartDownloadObserver{delivery: d, group: s, proxy: b}
	for i := 1; i <= 6; i++ {
		info.DownloadTotal.Store(int64(i) << 19)
		o.observe(adaptiveTracker{info: info}, now.Add(time.Duration(i)*time.Second), false)
	}
	_, changed := s.preferStream(m, all, all[:1], false)
	require.True(t, changed)
	d.Outcome, d.ErrorClass, d.Downloaded, d.SustainedRate = "response_then_error", "reset", 31<<20, 417<<10
	d.report(s, m)
	_, changed = s.preferStream(m, all, all[:1], false)
	require.False(t, changed, "a failed transfer cannot retain live speed preference")
}

func TestStreamQualityHistory(t *testing.T) {
	a, b := smartUDPTestProxy{name: "a", udp: true}, smartUDPTestProxy{name: "b", udp: true}
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "cdn.googlevideo.com"
	m.NetWork = C.UDP
	now := time.Now()
	first := int64(104)
	d := &smartDelivery{Network: "udp", stream: streamScope(m), EndpointID: "b", started: now.Add(-7 * time.Minute), Outcome: "response", Downloaded: 481 << 20, SustainedRate: 1282 << 10, FirstResponseMS: &first}
	s.streamResult(d, now)
	key := streamKey{d.stream, "b", C.UDP}
	v, ok := s.streams().Get(key)
	require.True(t, ok)
	require.Greater(t, v.score(now.Add(40*time.Minute)), 1.)
	require.Zero(t, v.score(now.Add(46*time.Minute)))
	for i := 1; i <= 10; i++ {
		_, changed := s.preferStream(m, all, all[:1], false)
		require.Equal(t, i != 10, changed)
	}
	_, changed := s.preferStream(m, all, all[:1], true)
	require.True(t, changed)
	d.Outcome = "mixed_destinations"
	require.False(t, s.streamResult(d, now))
	d.Outcome = "response_then_error"
	require.True(t, s.streamResult(d, now.Add(time.Second)))
	v, _ = s.streams().Get(key)
	require.Negative(t, v.score(now.Add(time.Minute)))
	require.False(t, v.live("media_fast", d, now.Add(2*time.Minute)))
	d.started = now.Add(2 * time.Minute)
	s.streamResult(d, now.Add(3*time.Minute))
	requireDeliveryPaths(t, all[:1], s.streamCandidates(m, all, all, now.Add(4*time.Minute)))
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(14*time.Minute)))
}
func TestStreamOnlyOwnSlowPenaltyCanRecover(t *testing.T) {
	now := time.Now()
	old := &smartDelivery{FlowID: "old", started: now}
	newer := &smartDelivery{FlowID: "new", started: now.Add(time.Second)}
	var v streamStatus
	require.True(t, v.live("media_slow", old, now))
	require.True(t, v.live("media_slow", newer, now.Add(time.Second)))
	require.False(t, v.live("media_recovered", old, now.Add(3*time.Second)))
	require.True(t, v.avoided(now.Add(4*time.Second)))
	require.True(t, v.live("media_recovered", newer, now.Add(6*time.Second)))
	require.False(t, v.avoided(now.Add(7*time.Second)))
	require.Positive(t, v.score(now.Add(7*time.Second)))
}
