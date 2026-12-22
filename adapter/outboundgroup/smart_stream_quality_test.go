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
	window := func(rate float64) string { return q.observe(false, now, 100, 10<<20, rate, false, 0) }
	require.Empty(t, window(streamFastRate))
	require.Equal(t, "media_fast", window(streamFastRate))
	q.observe(false, now, 100, 10<<20, 0, true, 0)
	require.Empty(t, window(streamFastRate))
	require.Empty(t, window(streamFastRate), "the same transfer is not a new success")
	for i := 0; i < 7; i++ {
		require.Empty(t, window(100<<10))
	}
	require.Equal(t, "media_slow", window(100<<10))
	require.Empty(t, window(streamFastRate))
	require.Equal(t, "media_recovered", window(streamFastRate))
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
		info.DownloadTotal.Store(int64(i) << 20)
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

func TestStreamPlaybackCapacity(t *testing.T) {
	now := time.Now()
	a, b := provenMediaRoute(now), provenMediaRoute(now)
	b.recent[0].rate = 10 << 20
	require.Greater(t, b.score(now), a.score(now))
	b.recent[0].at = now.Add(-30 * time.Minute)
	b.recent[1] = streamProof{at: now, bytes: 12 << 20, rate: 512 << 10, firstMS: 50}
	require.Less(t, b.score(now), a.score(now))
}

func TestStreamPlaybackTCPTrial(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	now := time.Now()
	key := streamKey{streamScope(m), "b", C.UDP}
	s.streams().Set(key, streamStatus{fastUntil: now.Add(time.Minute)})
	_, changed := s.preferStream(m, all, all[:1], true)
	require.False(t, changed)
	s.streams().Set(key, provenMediaRoute(now))
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), all[:1])
	picks, pinned, _, _, _ := s.dialCandidates(t.Context(), m, all, true)
	require.Equal(t, "b", picks[0].Name())
	require.False(t, pinned)
	require.Zero(t, s.mediaTCPWait(t.Context(), m, b, nil))
	s.streams().Set(streamKey{key.scope, "a", C.TCP}, provenMediaRoute(now))
	_, changed = s.preferStream(m, all, all[:1], true)
	require.False(t, changed)
}

func TestStreamPlaybackLateReply(t *testing.T) {
	now := time.Now()
	s := newTCPContractGroup(t, contractEchoProxy(t, "a"))
	key := streamKey{"googlevideo.com", "a", C.TCP}
	s.streams().Set(key, provenMediaRoute(now.Add(-time.Minute)))
	first := int64(7870)
	d := &smartDelivery{stream: key.scope, EndpointID: key.id, Network: "tcp", started: now.Add(-129 * time.Second), Outcome: "response", FirstResponseMS: &first, Downloaded: 4986}
	require.True(t, s.streamResult(d, now))
	v, _ := s.streams().Get(key)
	require.Negative(t, v.score(now))
	require.False(t, v.repeated(now))
	require.Zero(t, v.score(now.Add(3*time.Minute)))
}

func TestStreamPlaybackGap(t *testing.T) {
	now := time.Now()
	var q streamSample
	require.Empty(t, q.gap(now, 0, 2<<20))
	require.Empty(t, q.gap(now.Add(time.Minute), 0, 0))
	require.Empty(t, q.gap(now.Add(61*time.Second), 1500, 0))
	require.Equal(t, "media_wait", q.gap(now.Add(66*time.Second), 0, 0))
	require.Empty(t, q.gap(now.Add(70*time.Second), 1500, 0))
	require.Equal(t, "media_resumed", q.gap(now.Add(71*time.Second), 0, 1))
	require.Empty(t, q.gap(now.Add(72*time.Second), 0, 1))
}
func TestStreamPlaybackModestRate(t *testing.T) {
	var q streamSample
	for i := 0; i < 3; i++ {
		require.Empty(t, q.observe(true, time.Now(), 100, 12<<20, 450<<10, false, 0))
	}
}

func TestStreamPlaybackLiveDelayAndRecovery(t *testing.T) {
	now := time.Now()
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	d := &smartDelivery{FlowID: "f", Network: "tcp", EndpointID: "a", started: now, stream: streamScope(m), ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
	d.firstResponse(7870)
	info := &statistic.TrackerInfo{Metadata: m, Start: now}
	info.DownloadTotal.Store(4986)
	o := smartDownloadObserver{group: s, proxy: a, delivery: d}
	o.observe(adaptiveTracker{info: info}, now.Add(8*time.Second), false)
	requireDeliveryPaths(t, all[1:], s.streamCandidates(m, all, all, now.Add(9*time.Second)))
	for i := 1; i <= 6; i++ {
		info.DownloadTotal.Add(streamFastRate)
		o.observe(adaptiveTracker{info: info}, now.Add(time.Duration(i+8)*time.Second), false)
	}
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(15*time.Second)))
	for i := 1; i <= 24; i++ {
		info.DownloadTotal.Add(100 << 10)
		o.observe(adaptiveTracker{info: info}, now.Add(time.Duration(i+14)*time.Second), false)
	}
	requireDeliveryPaths(t, all[1:], s.streamCandidates(m, all, all, now.Add(39*time.Second)))
}

func TestStreamCapacityWindows(t *testing.T) {
	for _, tc := range []struct {
		name          string
		initial, rate int64
		windows       int
		want          string
	}{
		{"steady", 0, 400 << 10, 6, "media_slow"},
		{"decline", 2 << 20, 800 << 10, 4, "media_limited"},
		{"moderate", 0, 800 << 10, 6, "media_limited"},
		{"transient", 2 << 20, 400 << 10, 3, ""},
		{"healthy", 4 << 20, 1500 << 10, 6, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTCPContractGroup(t, contractEchoProxy(t, "a"))
			m := fallbackMetadata()
			m.Host = "video.googlevideo.com"
			now := time.Now()
			d := &smartDelivery{FlowID: "sample", Network: "tcp", EndpointID: "a", started: now, stream: streamScope(m), ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
			info := &statistic.TrackerInfo{Metadata: m, Start: now}
			o := smartDownloadObserver{group: s, proxy: s.GetProxies(false)[0], delivery: d}
			tick := func(rate int64) {
				now = now.Add(time.Second)
				info.DownloadTotal.Add(rate)
				o.observe(adaptiveTracker{info: info}, now, false)
			}
			if tc.initial > 0 {
				for i := 0; i < 6; i++ {
					tick(tc.initial)
				}
			}
			for i := 0; i < tc.windows*3; i++ {
				tick(tc.rate)
			}
			v, _ := s.streams().Get(streamKey{d.stream, "a", C.TCP})
			switch tc.want {
			case "media_slow":
				require.True(t, v.avoided(now))
			case "media_limited":
				require.False(t, v.avoided(now))
				require.Zero(t, v.score(now))
				require.Equal(t, now, v.lastSlow)
			default:
				require.False(t, v.avoided(now))
				require.Positive(t, v.score(now))
			}
		})
	}
}

func TestStreamCapacityRestart(t *testing.T) {
	id := "0123456789abcdef0123456789abcdef"
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, id)
	s := newTCPContractGroup(t, a, b)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	first := int64(50)
	now := time.Now()
	d := &smartDelivery{EndpointID: id, Network: "tcp", stream: streamScope(m), Outcome: "response", Downloaded: 117 << 20, SustainedRate: 2 << 20, FirstResponseMS: &first, started: now.Add(-time.Minute)}
	s.streamResult(d, now.Add(-time.Second))
	restarted := newTCPContractGroup(t, a, b)
	restarted.configName = s.configName
	_, changed := restarted.preferStream(m, []C.Proxy{a, b}, []C.Proxy{a}, true)
	require.True(t, changed)
	require.Zero(t, restarted.mediaTCPWait(t.Context(), m, b, nil))
}

func TestStreamCapacityHistoryLimits(t *testing.T) {
	now := time.Now()
	key := streamKey{"googlevideo.com", "deadbeefdeadbeefdeadbeefdeadbeef", C.TCP}
	s := newTCPContractGroup(t)
	save := func(start, at time.Duration, rate int64) { s.saveMedia(key, now.Add(start), now.Add(at), rate) }
	restored := func() *Smart { r := newTCPContractGroup(t); r.configName = s.configName; return r }
	save(-3*time.Hour, -2*time.Hour, 0)
	save(-3*time.Hour, -time.Hour, 2<<20)
	r := restored()
	score, _ := r.streamRank(key, now)
	require.Negative(t, score)
	score, _ = r.streamRank(key, now.Add(2*time.Hour))
	require.Zero(t, score)
	save(-time.Hour, -time.Minute, 2<<20)
	r = restored()
	score, _ = r.streamRank(key, now)
	require.Positive(t, score)
	key.network = C.UDP
	score, _ = r.streamRank(key, now)
	require.Zero(t, score)
	key.network = C.TCP
	key.scope = "hls.ttvnw.net"
	score, _ = r.streamRank(key, now)
	require.Zero(t, score)
}

func TestStreamCapacityIdleResetsDemand(t *testing.T) {
	var q streamSample
	for i := 0; i < 10; i++ {
		for j := 0; j < 5; j++ {
			require.Empty(t, q.observe(false, time.Now(), 0, 10<<20, 400<<10, false, 0))
		}
		require.Empty(t, q.observe(false, time.Now(), 0, 10<<20, 0, true, 0))
	}
}

func TestStreamCapacityReordersCachedWinner(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	now := time.Now()
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), all[:1])
	for _, p := range all {
		v := provenMediaRoute(now.Add(-time.Minute))
		if p.Name() == a.Name() {
			require.True(t, v.live("media_limited", &smartDelivery{started: now.Add(-time.Second), FlowID: "slow"}, now))
		}
		s.streams().Set(streamKey{streamScope(m), p.Name(), C.TCP}, v)
	}
	picks, pinned, _, _, _ := s.dialCandidates(t.Context(), m, all, true)
	require.False(t, pinned)
	requireDeliveryPaths(t, []C.Proxy{b, a}, picks)
}
