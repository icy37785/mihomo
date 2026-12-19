package outboundgroup

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type guardExit struct{ C.Proxy }

func (guardExit) Type() C.AdapterType { return C.Direct }
func TestGuardSilentStats(t *testing.T) {
	p := guardExit{contractEchoProxy(t, "silent")}
	s := newTCPContractGroup(t, p)
	m := auditMetadata()
	m.NetWork = C.TCP
	m.SmartBlock = "normal"
	target := scoreTarget(m)
	node := routeID(p)
	key := smart.FormatDBKey(smart.KeyTypeStats, s.configName, s.Name(), target, node)
	rec := s.store.GetOrCreateAtomicRecord(key, s.Name(), s.configName, target, node)
	s.recordConnectionStats(m, p, nil, 100, 0, 317, 0, 0, 0, 184, nil, nil, nil)
	require.Zero(t, rec.Success())
	require.Zero(t, rec.Failure())
}
func TestGuardParallelMedia(t *testing.T) {
	calls := 0
	started := make(chan struct{})
	first := cachedHopProxy{smartUDPTestProxy{name: "main", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
		calls++
		if calls == 2 {
			select {
			case <-started:
				return nil, context.DeadlineExceeded
			case <-ctx.Done():
			}
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}, "hop"}
	sibling := cachedHopProxy{smartUDPTestProxy{name: "sibling", udp: true, listen: func(context.Context) (C.PacketConn, error) { return streamPacket{node: "sibling"}, nil }}, "hop"}
	spare := cachedHopProxy{smartUDPTestProxy{name: "other", udp: true, listen: func(context.Context) (C.PacketConn, error) { close(started); return streamPacket{node: "other"}, nil }}, "independent"}
	s := smartUDPTestGroup(t, first, sibling, spare)
	m := &C.Metadata{Host: "video.googlevideo.com", DstPort: 443, NetWork: C.UDP}
	now := time.Now()
	s.streams().Set(streamKey{streamScope(m), "main", C.UDP}, provenMediaRoute(now))
	s.streams().Set(streamKey{streamScope(m), "sibling", C.UDP}, streamStatus{bulkUntil: now.Add(time.Minute)})
	s.streams().Set(streamKey{streamScope(m), "other", C.UDP}, streamStatus{replyUntil: now.Add(time.Minute)})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	pc, err := s.ListenPacketContext(ctx, m)
	require.NoError(t, err)
	defer pc.Close()
	require.Equal(t, "other", pc.Chains()[0])
	require.Less(t, time.Since(now), 1200*time.Millisecond)
}

func TestGuardTCPHistory(t *testing.T) {
	p := contractEchoProxy(t, "video")
	s := newTCPContractGroup(t, p)
	m := fallbackMetadata()
	m.Host = "video.googlevideo.com"
	audit := map[string]int{}
	s.streams().Set(streamKey{streamScope(m), routeID(p), C.UDP}, provenMediaRoute(time.Now()))
	require.Zero(t, s.mediaTCPWait(t.Context(), m, p, audit))
	require.Equal(t, 1, audit["media_tcp_no_history"])
	s.streams().Set(streamKey{streamScope(m), routeID(p), C.TCP}, provenMediaRoute(time.Now()))
	require.Positive(t, s.mediaTCPWait(t.Context(), m, p, audit))
	require.Greater(t, audit["media_tcp_score_x100"], 100)
}

type guardLatePacket struct {
	streamPacket
	closed chan struct{}
}

func (p guardLatePacket) Close() error { close(p.closed); return nil }

func TestGuardLatePacket(t *testing.T) {
	closed := make(chan struct{})
	stalled := smartUDPTestProxy{name: "stalled", udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
		<-ctx.Done()
		return guardLatePacket{streamPacket{node: "stalled"}, closed}, nil
	}}
	spare := smartUDPTestProxy{name: "spare", udp: true, listen: func(context.Context) (C.PacketConn, error) { return streamPacket{node: "spare"}, nil }}
	s := smartUDPTestGroup(t, stalled, spare)
	r, launched := s.raceMediaRetry(t.Context(), &C.Metadata{}, stalled, spare, 650*time.Millisecond, time.Now().Add(time.Second), &smartExternalChoice{})
	require.True(t, launched)
	require.NoError(t, r.err)
	require.True(t, r.backup)
	defer r.pc.Close()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("late socket leaked")
	}
}
