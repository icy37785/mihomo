package outboundgroup

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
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

func TestYouTubeUDPWeakReplyNeedsTwoIndependentFlows(t *testing.T) {
	s := newTCPContractGroup(t)
	now := time.Now()
	makeReply := func(start time.Time) *smartDelivery {
		first := int64(55)
		return &smartDelivery{
			FlowID:  fmt.Sprintf("flow-%d", start.UnixNano()),
			Network: "udp", stream: "googlevideo.com", EndpointID: "bad",
			Outcome: "response", FirstResponseMS: &first, Downloaded: 10 << 10,
			Uploaded: 8 << 10, LifetimeMS: 60_000, started: start,
		}
	}
	require.True(t, weakUDPReply(makeReply(now)))
	firstReply := makeReply(now)
	require.False(t, s.streamResult(firstReply, now))
	v, ok := s.streams().Get(streamKey{"googlevideo.com", "bad", C.UDP})
	require.True(t, ok)
	require.Equal(t, "media_udp_weak_miss", firstReply.HealthAction)
	secondReply := makeReply(now.Add(time.Second))
	require.True(t, s.streamResult(secondReply, now.Add(time.Second)))
	v, _ = s.streams().Get(streamKey{"googlevideo.com", "bad", C.UDP})
	require.True(t, v.avoided(now.Add(time.Second)))
	require.Equal(t, "media_udp_weak_avoid", secondReply.HealthAction)
}

func TestYouTubeUDPUnobservedWeakReplyNeedsTwoIndependentFlows(t *testing.T) {
	s := newTCPContractGroup(t)
	now := time.Now()
	makeUnobserved := func(start time.Time) *smartDelivery {
		return &smartDelivery{
			FlowID:  fmt.Sprintf("unobserved-%d", start.UnixNano()),
			Network: "udp", stream: "googlevideo.com", EndpointID: "bad",
			Outcome: "unobserved", Downloaded: 10 << 10, Uploaded: 8 << 10,
			LifetimeMS: 60_000, started: start,
		}
	}
	first := makeUnobserved(now)
	require.True(t, weakUDPReply(first))
	require.False(t, s.streamResult(first, now))
	require.Equal(t, "media_udp_weak_miss", first.HealthAction)
	second := makeUnobserved(now.Add(time.Second))
	require.True(t, s.streamResult(second, now.Add(time.Second)))
	require.Equal(t, "media_udp_weak_avoid", second.HealthAction)
	v, ok := s.streams().Get(streamKey{"googlevideo.com", "bad", C.UDP})
	require.True(t, ok)
	require.True(t, v.avoided(now.Add(time.Second)))
}

func seedMedia(t *testing.T, m *C.Metadata) string {
	t.Helper()
	k := mediaHost(m)
	require.NotEmpty(t, k)
	learnedMediaHosts.Set(k, struct{}{})
	t.Cleanup(func() { learnedMediaHosts.Delete(k) })
	return k
}

func TestLiveWeakAcrossFirstReads(t *testing.T) {
	s := newTCPContractGroup(t)
	m := &C.Metadata{Host: "edge.example", DstPort: 443, NetWork: C.UDP}
	k := streamKey{seedMedia(t, m), "bad", C.UDP}
	start := time.Now()
	for i := 0; i < 2; i++ {
		at := start.Add(time.Duration(i) * 15 * time.Second)
		d := &smartDelivery{Network: "udp", EndpointID: "bad", started: at, ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
		d.initMedia(m)
		s.liveMediaReply(d, time.Now())
		o := smartDownloadObserver{delivery: d, group: s}
		info := &statistic.TrackerInfo{Metadata: m, Start: at}
		o.observeStream(info, at.Add(11*time.Second), 5000, 32000, 0)
		v, ok := s.streams().Get(k)
		require.True(t, ok)
		require.Equal(t, i == 1, v.avoided(at.Add(12*time.Second)))
		d.Downloaded, d.Uploaded, d.LifetimeMS, d.Outcome = 32000, 5000, 12000, "unobserved"
		require.False(t, s.streamResult(d, at.Add(12*time.Second)))
		require.Empty(t, d.HealthAction)
	}
}

func TestMediaDomainIsObservable(t *testing.T) {
	d := &smartDelivery{Network: "udp", stream: "googlevideo.com", MediaDomain: "googlevideo.com"}
	data, err := json.Marshal(d)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	require.Equal(t, "googlevideo.com", got["media_domain"])
}

func TestOldMediaHistoryIsIgnoredUntilVersionedEvidence(t *testing.T) {
	s := newTCPContractGroup(t)

	id := "0123456789abcdef0123456789abcdef"
	scope := "old.example"
	tag := scope + "/tcp"
	key := streamKey{scope, id, C.TCP}
	t.Cleanup(func() { learnedMediaHosts.Delete(scope); learnedMediaHosts.Delete("legacy.example") })
	for _, version := range []int{0, 1, 2} {
		s.store.UpdateNodeState(s.Name(), s.configName, id, func(n *smart.NodeState) {
			n.Media = map[string]smart.MediaSample{tag: {At: time.Now().UnixMilli(), Slow: true}}
			n.MediaVersion = version
			n.ExitRegion = "JP"
			n.Media["legacy.example/udp"] = smart.MediaSample{At: time.Now().UnixMilli()}
		})

		r := newTCPContractGroup(t)
		r.configName, r.store = s.configName, s.store
		_, ok := r.streams().Get(key)
		require.False(t, ok)
		_, ok = learnedMediaHosts.Get(scope)
		require.False(t, ok)

	}
	s.saveMedia(streamKey{scope, id, C.TCP}, time.Now().Add(-time.Second), smart.MediaSample{At: time.Now().UnixMilli(), Rate: 2 << 20})
	raw, ok := s.store.NodeStateBytes(s.Name(), s.configName, id)
	require.True(t, ok)
	var state smart.NodeState
	require.NoError(t, json.Unmarshal(raw, &state))
	require.Equal(t, mediaHistoryVersion, state.MediaVersion)
	require.Len(t, state.Media, 1)
	require.Equal(t, "JP", state.ExitRegion)
	require.Equal(t, int64(2<<20), state.Media[tag].Rate)
	restarted := newTCPContractGroup(t)
	restarted.configName = s.configName
	_, ok = restarted.streams().Get(key)
	require.True(t, ok)
	_, ok = learnedMediaHosts.Get(scope)
	require.True(t, ok)
}

func TestYouTubeMediaWindowReportsRate(t *testing.T) {
	old := statistic.SmartTrafficObservationEnabled()
	statistic.SetSmartTrafficObservation(true)
	defer statistic.SetSmartTrafficObservation(old)
	events := log.Subscribe()
	defer log.UnSubscribe(events)
	now := time.Now()
	m := &C.Metadata{Host: "edge.googlevideo.com", DstPort: 443, NetWork: C.UDP}
	info := &statistic.TrackerInfo{Start: now, Metadata: m}
	d := &smartDelivery{FlowID: "decision-id", EndpointID: "exit", Network: "udp", started: now, ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
	d.initMedia(m)
	o := smartDownloadObserver{delivery: d, group: newTCPContractGroup(t), proxy: smartUDPTestProxy{name: "winner"}}
	for i, size := range []int64{8 << 20, 0, 2 << 20} {
		info.DownloadTotal.Add(size)
		o.observe(adaptiveTracker{info: info}, now.Add(time.Duration(i+1)*31*time.Second), false)
		var row map[string]any
		smartLogRecord(t, events, "SmartDecision", "smart_media_window", &row)
		require.Equal(t, "decision-id", row["flow_id"])
		require.Equal(t, "id", row["tracker_id"])
		require.Equal(t, "winner", row["node"])
		require.Equal(t, "googlevideo.com", row["media_domain"])
		require.Equal(t, float64(size), row["downloaded_bytes"])
		require.InDelta(t, float64(size)/31, row["download_bytes_per_second"], 0.01)
		require.NotContains(t, row, "destination")
		if size == 0 {
			require.Equal(t, float64(31000), row["download_idle_ms"])
		}
	}
}

func TestNonYouTubeUDPSmallReplyIsNotWeakVideoEvidence(t *testing.T) {
	now := time.Now()
	first := int64(55)
	d := &smartDelivery{Network: "udp", stream: "", EndpointID: "bad", Outcome: "response", FirstResponseMS: &first, Downloaded: 10 << 10, Uploaded: 8 << 10, LifetimeMS: 60_000, started: now}
	require.False(t, weakUDPReply(d))
}

func TestLearnedMediaUDPSmallReplyIsWeakEvidence(t *testing.T) {
	now := time.Now()
	first := int64(55)
	d := &smartDelivery{Network: "udp", stream: "cdn-live.example", EndpointID: "bad", Outcome: "response", FirstResponseMS: &first, Downloaded: 33 << 10, Uploaded: 4 << 10, LifetimeMS: 31_000, started: now}
	require.True(t, weakUDPReply(d))
}

func TestUnknownMediaHostIsBehaviorClassified(t *testing.T) {
	for _, network := range []string{"tcp", "udp"} {
		m := &C.Metadata{Host: network + ".example", DstPort: 8443}
		k := mediaHost(m)
		require.Empty(t, streamScope(m))
		now := time.Now()
		d := &smartDelivery{Network: network, started: now}
		d.initMedia(m)
		d.Outcome, d.Uploaded, d.Downloaded = "response", 4000, 520<<10
		d.observeSegment(now.Add(5 * time.Second))
		require.Empty(t, streamScope(m))
		at := now.Add(10 * time.Second)
		seg := &smartDelivery{Network: network, started: at}
		seg.initMedia(m)
		seg.Outcome, seg.Uploaded, seg.Downloaded = "response", 4000, 520<<10
		seg.observeSegment(at.Add(5 * time.Second))
		require.Equal(t, k, streamScope(m))
		learnedMediaHosts.Delete(k)
		mediaSegments.Delete(k)
	}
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
	key := streamKey{"123456789abcdef0123456789abcdef0", "deadbeefdeadbeefdeadbeefdeadbeef", C.TCP}
	s := newTCPContractGroup(t)
	save := func(start, at time.Duration, rate int64) {
		s.saveMedia(key, now.Add(start), smart.MediaSample{At: now.Add(at).UnixMilli(), Rate: rate})
	}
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

func TestStreamScopeRequiresCDN(t *testing.T) {
	m := fallbackMetadata()
	m.SmartBusiness = "YouTube"
	for _, host := range []string{"www.youtube.com", "i.ytimg.com", "googlevideo.com.example.org", "", "192.0.2.1"} {
		m.Host = host
		require.Empty(t, streamScope(m), host)
	}
	m.ObservationHost = "R1.GoogleVideo.Com."
	require.Equal(t, "googlevideo.com", streamScope(m))
	m.ObservationHost = "i.ytimg.com"
	m.Host = "r1.googlevideo.com"
	require.Empty(t, streamScope(m))
}

func TestStreamSlowProbation(t *testing.T) {
	now := time.Now()
	var v streamStatus
	a := &smartDelivery{FlowID: "a", started: now.Add(-time.Second)}
	require.True(t, v.live("media_slow", a, now))
	require.False(t, v.avoided(now.Add(3*time.Minute)))
	require.Negative(t, v.score(now.Add(13*time.Minute)))
	require.Zero(t, v.score(now.Add(16*time.Minute)))
	b := &smartDelivery{FlowID: "b", started: now.Add(4 * time.Minute)}
	require.True(t, v.live("media_slow", b, now.Add(5*time.Minute)))
	require.Greater(t, v.score(now.Add(15*time.Minute)), v.score(now.Add(9*time.Minute)))
	require.Negative(t, v.score(now.Add(22*time.Minute)))
	require.Zero(t, v.score(now.Add(36*time.Minute)))
	require.False(t, v.avoided(now.Add(9*time.Minute)))
	v.recent[0] = streamProof{at: now.Add(8 * time.Minute), rate: 2 << 20, bytes: 8 << 20}
	require.Greater(t, v.score(now.Add(9*time.Minute)), 1.)
}

func TestSmartPoolAudit(t *testing.T) {
	m := fallbackMetadata()
	m.SmartBusiness = "YouTube"
	a := &smartMemberIndex{ids: map[string]string{"one": "a", "two": "b", "alias": "a"}}
	b := &smartMemberIndex{ids: map[string]string{"renamed": "b", "two": "a"}}
	c := &smartMemberIndex{ids: map[string]string{"one": "c", "two": "b"}}
	x := a.poolAudit(m, 1)
	require.Equal(t, 2, x["exits"])
	require.NotContains(t, x, "video_cdn")
	m.Host = "v.googlevideo.com"
	require.Equal(t, 1, a.poolAudit(m, 2)["video_cdn"])
	require.NotContains(t, x, "video_cdn")
	require.Equal(t, x["pool_id"], b.poolAudit(m, 2)["pool_id"])
	require.NotEqual(t, x["pool_id"], c.poolAudit(m, 2)["pool_id"])
}

func TestStreamProbationRanksEligibleAlternatives(t *testing.T) {
	a, b := contractEchoProxy(t, "a"), contractEchoProxy(t, "b")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "v.googlevideo.com"
	now := time.Now()
	for i, p := range all {
		var v streamStatus
		at := now.Add(-time.Duration(3+i*10) * time.Minute)
		require.True(t, v.live("media_slow", &smartDelivery{FlowID: p.Name(), started: at}, at))
		s.streams().Set(streamKey{streamScope(m), routeID(p), C.TCP}, v)
	}
	picks, changed := s.preferStream(m, all, all[:1], true)
	require.True(t, changed)
	require.Equal(t, "b", picks[0].Name())
}

func TestStreamDeferSlowRace(t *testing.T) {
	a, b, c := contractEchoProxy(t, "cached"), contractEchoProxy(t, "slow"), contractEchoProxy(t, "healthy")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "r1.googlevideo.com"
	now := time.Now()
	var v streamStatus
	require.True(t, v.live("media_slow", &smartDelivery{started: now.Add(-6 * time.Minute), FlowID: "bad"}, now.Add(-5*time.Minute)))
	s.streams().Set(streamKey{streamScope(m), routeID(b), C.TCP}, v)
	_, pool := s.dialMembers(t.Context(), m, false, false)
	requireDeliveryPaths(t, []C.Proxy{a, c}, pool)
	requireDeliveryPaths(t, []C.Proxy{c}, s.cachedAlternates(t.Context(), m, all, pool, a, &smartExternalChoice{}))
	requireDeliveryPaths(t, all[:2], s.streamCandidates(m, all, all[:2], now))
	m.SmartAttempt = 2
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now))
}

func TestStreamSlowHistoryWhileRunning(t *testing.T) {
	s := newTCPContractGroup(t)
	now := time.Now()
	key := streamKey{"123456789abcdef0123456789abcdef0", "0123456789abcdef0123456789abcdef", C.TCP}
	ms := int64(51)
	d := &smartDelivery{stream: key.scope, EndpointID: key.id, Network: "tcp", Outcome: "response", Downloaded: 12 << 20, FirstResponseMS: &ms, SustainedRate: 41000, started: now.Add(-4*time.Hour - time.Minute)}
	require.True(t, s.streamResult(d, now.Add(-4*time.Hour)))
	for _, group := range []*Smart{s, newTCPContractGroup(t)} {
		group.configName = s.configName
		score, _ := group.streamRank(key, now)
		require.Negative(t, score)
		score, _ = group.streamRank(key, now.Add(21*time.Hour))
		require.Negative(t, score)
		score, _ = group.streamRank(key, now.Add(streamSlowHintAge))
		require.Zero(t, score)
	}
	d.SustainedRate = 2 << 20
	d.started = now.Add(-time.Minute)
	s.streamResult(d, now)
	score, _ := s.streamRank(key, now)
	require.Greater(t, score, 1.)
}

func TestStreamRecoveryOnlyClearsOwnHint(t *testing.T) {
	s := newTCPContractGroup(t)
	key := streamKey{"123456789abcdef0123456789abcdef0", "0123456789abcdef0123456789abcdef", C.TCP}
	now := time.Now()
	for _, at := range []time.Time{now.Add(-time.Hour), now} {
		s.saveMedia(key, at.Add(-time.Second), smart.MediaSample{At: at.UnixMilli(), Slow: true})
	}
	read := func() float64 {
		r := newTCPContractGroup(t)
		r.configName = s.configName
		score, _ := r.streamRank(key, now)
		return score
	}
	s.saveMedia(key, now.Add(-time.Hour), smart.MediaSample{})
	require.Negative(t, read())
	s.saveMedia(key, now, smart.MediaSample{})
	require.Zero(t, read())
}

func TestStreamCachedAlternateQuality(t *testing.T) {
	a, b, c := contractEchoProxy(t, "first"), contractEchoProxy(t, "unknown"), contractEchoProxy(t, "fast")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "r1.googlevideo.com"
	s.streams().Set(streamKey{streamScope(m), routeID(c), C.TCP}, provenMediaRoute(time.Now()))
	eligible := map[string]C.Proxy{a.Name(): a, b.Name(): b, c.Name(): c}
	got := s.distinctAlternates(t.Context(), m, all, all, a, &smartExternalChoice{}, eligible, all)
	requireDeliveryPaths(t, []C.Proxy{c, b}, got)
}

func TestStreamRestoredPenaltyCannotWinInitialRace(t *testing.T) {
	a, b, c := contractEchoProxy(t, "cached"), contractEchoProxy(t, "slow"), contractEchoProxy(t, "healthy")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "r1.googlevideo.com"
	now := time.Now()
	key := streamKey{streamScope(m), routeID(b), C.TCP}
	s.streams().Set(key, streamStatus{hint: smart.MediaSample{At: now.Add(-5 * time.Minute).UnixMilli(), Slow: true}})
	requireDeliveryPaths(t, []C.Proxy{a, c}, s.streamCandidates(m, all, all, now))
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(20*time.Minute)))
	s.streams().Set(key, streamStatus{hint: smart.MediaSample{At: now.Add(-time.Minute).UnixMilli()}})
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now))
	m.SmartAttempt = 2
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now))
}

func TestStreamNextDaySlowTrial(t *testing.T) {
	a, b := contractEchoProxy(t, "slow"), contractEchoProxy(t, "peer")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.Host = "r1.googlevideo.com"
	now := time.Now()
	key := streamKey{streamScope(m), routeID(a), C.TCP}
	s.streams().Set(key, streamStatus{hint: smart.MediaSample{At: now.Add(-25 * time.Hour).UnixMilli(), Slow: true}})
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now))
	ranked, changed := s.preferStream(m, all, all, true)
	require.True(t, changed)
	requireDeliveryPaths(t, []C.Proxy{b, a}, ranked)
}

func TestWeakUDPDoesNotTeachMedia(t *testing.T) {
	s := newTCPContractGroup(t)
	for _, purpose := range []string{"general", "latency"} {
		m := &C.Metadata{Host: purpose + ".weak.example", DstPort: 443, NetWork: C.UDP}
		t.Cleanup(func() { learnedMediaHosts.Delete(mediaHost(m)) })
		for i := 0; i < 4; i++ {
			d := &smartDelivery{Network: "udp", Purpose: purpose, Outcome: "unobserved", Uploaded: 10676, Downloaded: 12007, LifetimeMS: 61000, started: time.Now().Add(-61 * time.Second)}
			d.initMedia(m)
			d.report(s, m)
			require.Empty(t, streamScope(m))
			require.Empty(t, d.MediaDomain)
		}
	}
}

func TestMediaLimitedHysteresis(t *testing.T) {
	var q streamSample
	tick := func(rate float64) string { return q.observe(true, time.Now(), 1000, 12<<20, rate, false, 4) }
	require.Empty(t, tick(streamFastRate))
	require.Equal(t, "media_fast", tick(streamFastRate))
	for i := 0; i < 8; i++ {
		require.Empty(t, tick(980<<10))
	}
	for i := 0; i < 3; i++ {
		require.Empty(t, tick(800<<10))
	}
	require.Equal(t, "media_limited", tick(800<<10))
	for i := 0; i < 2; i++ {
		require.Empty(t, tick(streamFastRate))
	}
	require.Equal(t, "media_recovered", tick(streamFastRate))
}

func TestSustainedBulkDoesNotTeachMedia(t *testing.T) {
	s := newTCPContractGroup(t)
	m := fallbackMetadata()
	m.Host = "bulk-only.example"
	t.Cleanup(func() { learnedMediaHosts.Delete(m.Host) })
	now := time.Now()
	info := &statistic.TrackerInfo{Metadata: m, Start: now}
	d := &smartDelivery{Network: "tcp", Purpose: "general", started: now, ConfigurationID: smartexternal.Default.Identity().ConfigurationID}
	d.initMedia(m)
	o := smartDownloadObserver{delivery: d, group: s, proxy: contractEchoProxy(t, "a")}
	for i := 1; i <= 30; i++ {
		info.UploadTotal.Add(100)
		info.DownloadTotal.Add(1 << 20)
		o.observe(adaptiveTracker{info: info}, now.Add(time.Duration(i)*time.Second), false)
	}
	require.Empty(t, streamScope(m))
	require.Empty(t, d.MediaDomain)
	require.Positive(t, d.windows)
}
