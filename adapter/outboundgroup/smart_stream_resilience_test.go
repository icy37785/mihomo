package outboundgroup

import (
	"context"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func provenMediaRoute(now time.Time) streamStatus {
	var v streamStatus
	v.recent[0] = streamProof{at: now, bytes: 100 << 20, rate: 2 << 20, firstMS: 140}
	return v
}

func TestMediaRetryAfterTimeout(t *testing.T) {
	var tried []string
	first := smartUDPTestProxy{name: "fast", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
		tried = append(tried, "fast")
		if len(tried) == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return streamPacket{node: "fast"}, nil
	}}
	spare := smartUDPTestProxy{name: "other", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
		tried = append(tried, "other")
		return streamPacket{node: "other"}, nil
	}}
	s := smartUDPTestGroup(t, first, spare)
	m := &C.Metadata{Host: "video.googlevideo.com", DstPort: 443, NetWork: C.UDP}
	key := streamKey{streamScope(m), "fast", C.UDP}
	s.streams().Set(key, provenMediaRoute(time.Now()))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	pc, err := s.ListenPacketContext(ctx, m)
	require.NoError(t, err)
	defer pc.Close()
	require.Equal(t, []string{"fast", "fast"}, tried)
	v, _ := s.streams().Get(key)
	require.Greater(t, v.udpFloor(time.Now()), 450*time.Millisecond)
}

func TestMediaShortMisses(t *testing.T) {
	now := time.Now()
	s := smartUDPTestGroup(t)
	d := &smartDelivery{stream: "googlevideo.com", Network: "udp", EndpointID: "spare", Outcome: "unobserved", LifetimeMS: 897, Uploaded: 1250}
	key := streamKey{d.stream, d.EndpointID, C.UDP}
	for i := 0; i < 2; i++ {
		d.started = now.Add(-time.Second)
		d.written.Store(d.started)
		s.streamResult(d, now)
		now = now.Add(2 * time.Second)
	}
	v, _ := s.streams().Get(key)
	require.True(t, v.avoided(now))
}

func TestMediaSharedTimeout(t *testing.T) {
	now := time.Now()
	key := streamKey{"googlevideo.com", "x", C.UDP}
	s := smartUDPTestGroup(t)
	s.streams().Set(key, provenMediaRoute(now))
	results := make(chan bool, 12)
	for i := 0; i < 12; i++ {
		go func() {
			results <- s.mediaTimeout(key, now.Add(-time.Second), now, 544*time.Millisecond, time.Second, true)
		}()
	}
	allowed := 0
	for i := 0; i < 12; i++ {
		if <-results {
			allowed++
		}
	}
	require.Equal(t, 1, allowed)
	v, _ := s.streams().Get(key)
	require.Equal(t, 816*time.Millisecond, v.udpFloor(now))
	require.Equal(t, 450*time.Millisecond, v.udpFloor(now.Add(31*time.Second)))
	require.False(t, s.mediaTimeout(key, now.Add(4*time.Second), now.Add(5*time.Second), 816*time.Millisecond, time.Millisecond, true))
	require.False(t, s.mediaTimeout(key, now.Add(6*time.Second), now.Add(7*time.Second), 816*time.Millisecond, time.Second, false))
	require.Equal(t, 400*time.Millisecond, mediaReserveBudget(800*time.Millisecond, true))
	require.Equal(t, 650*time.Millisecond, mediaReserveBudget(2*time.Second, true))
	require.Equal(t, 100*time.Millisecond, mediaReserveBudget(100*time.Millisecond, false))
}

func TestMediaShortMissBoundaries(t *testing.T) {
	now := time.Now()
	key := streamKey{"googlevideo.com", "spare", C.UDP}
	s := smartUDPTestGroup(t)
	sample := func(outcome string, age time.Duration, uploaded int64, start, at time.Time) string {
		d := &smartDelivery{Network: "udp", stream: key.scope, EndpointID: key.id, Outcome: outcome, Uploaded: uploaded, started: start}
		d.written.Store(at.Add(-age))
		if outcome == "response" {
			first := int64(145)
			d.FirstResponseMS = &first
			d.Downloaded = 4096
		}
		s.streamResult(d, at)
		return d.HealthAction
	}
	start := now.Add(-time.Second)
	for _, outcome := range []string{"stale", "mixed_destinations", "canceled", "idle"} {
		require.Empty(t, sample(outcome, time.Second, 7500, start, now))
	}
	require.Empty(t, sample("unobserved", 48*time.Millisecond, 6250, start, now))
	require.Empty(t, sample("unobserved", time.Second, 116, start, now))
	require.Equal(t, "media_udp_short_miss", sample("unobserved", time.Second, 7500, start, now))
	require.Empty(t, sample("unobserved", time.Second, 7500, start, now.Add(time.Second)))
	require.Empty(t, sample("response", time.Second, 7500, now.Add(time.Second), now.Add(2*time.Second)))
	require.Equal(t, "media_udp_short_miss", sample("unobserved", 631*time.Millisecond, 5240, now.Add(3*time.Second), now.Add(4*time.Second)))
	require.Equal(t, "media_udp_short_avoid", sample("unobserved", 897*time.Millisecond, 3750, now.Add(5*time.Second), now.Add(6*time.Second)))
	v, _ := s.streams().Get(key)
	require.True(t, v.avoided(now.Add(50*time.Second)))
	require.False(t, v.avoided(now.Add(52*time.Second)))
	require.Zero(t, v.lastIssue)
}

func TestMediaTCPMeasuredHeadStart(t *testing.T) {
	for _, pinned := range []bool{true, false} {
		fast := tcpContractExit("proven", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
			select {
			case <-time.After(430 * time.Millisecond):
				return tcpContractConn("proven"), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		spare := contractEchoProxy(t, "spare")
		all := []C.Proxy{fast, spare}
		s := newTCPContractGroup(t, all...)
		m := fallbackMetadata()
		m.Host = "video.googlevideo.com"
		s.selectCandidates(m, all, true)
		if pinned {
			s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), all[:1])
		}
		key := streamKey{streamScope(m), "proven", C.TCP}
		s.streams().Set(key, provenMediaRoute(time.Now()))
		conn, err := s.DialContext(t.Context(), m)
		require.NoError(t, err)
		requireTCPContractPayload(t, conn, "proven")
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		require.LessOrEqual(t, s.mediaTCPWait(ctx, m, fast, nil), 100*time.Millisecond)
		cancel()
		m.Host = "other.example"
		require.Zero(t, s.mediaTCPWait(t.Context(), m, fast, nil))
		m.Host = "video.googlevideo.com"
		v := provenMediaRoute(time.Now())
		v.issue(time.Now(), time.Now())
		s.streams().Set(key, v)
		require.Zero(t, s.mediaTCPWait(t.Context(), m, fast, nil))
	}
}

func TestMediaBackupBound(t *testing.T) {
	var all []C.Proxy
	count := 0
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		all = append(all, smartUDPTestProxy{name: name, udp: true, listen: func(ctx context.Context) (C.PacketConn, error) { count++; return nil, context.DeadlineExceeded }})
	}
	s := smartUDPTestGroup(t, all...)
	m := &C.Metadata{Host: "v.googlevideo.com", DstPort: 443, NetWork: C.UDP}
	_, err := s.ListenPacketContext(t.Context(), m)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 4, count)
}

func TestMediaBackupEvidence(t *testing.T) {
	now := time.Now()
	old := streamStatus{bulkUntil: now.Add(-4 * time.Minute)}
	reply := streamStatus{replyUntil: now.Add(time.Minute)}
	require.Zero(t, old.score(now))
	require.Greater(t, old.backupScore(now), reply.backupScore(now))
	require.Zero(t, old.backupScore(now.Add(7*time.Minute)))
	old.lastMiss = now
	require.Negative(t, old.backupScore(now))
	old.issue(now, now)
	require.Negative(t, old.backupScore(now))
}

func TestMediaBackupCapacityBeforeHop(t *testing.T) {
	now := time.Now()
	a := cachedHopProxy{contractEchoProxy(t, "fast"), "shared"}
	b := cachedHopProxy{contractEchoProxy(t, "small"), "independent"}
	all := []C.Proxy{b, a}
	s := smartUDPTestGroup(t, all...)
	key := streamKey{"scope", routeID(a), C.UDP}
	s.streams().Set(key, provenMediaRoute(now))
	s.streams().Set(streamKey{"scope", routeID(b), C.UDP}, streamStatus{replyUntil: now.Add(time.Minute)})
	best, _ := s.mediaBackupIndex("scope", all, now, s.getPriorityFactor(a.Name()), map[string]bool{"shared": true}, false)
	require.Equal(t, 1, best)
	s.streams().Set(streamKey{"scope", routeID(a), C.TCP}, provenMediaRoute(now))
	s.streams().Set(key, streamStatus{})
	s.streams().Set(streamKey{"scope", routeID(b), C.UDP}, streamStatus{})
	best, score := s.mediaBackupIndex("scope", all, now, s.getPriorityFactor(a.Name()), nil, false)
	require.Equal(t, 1, best)
	require.Zero(t, score)
	s.streams().Set(key, streamStatus{pendingUntil: now.Add(time.Second)})
	best, _ = s.mediaBackupIndex("scope", all, now, s.getPriorityFactor(a.Name()), nil, false)
	require.Zero(t, best)
}
