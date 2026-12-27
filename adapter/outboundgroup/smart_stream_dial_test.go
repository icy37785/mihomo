package outboundgroup

import (
	"context"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type streamPacket struct {
	smartUDPTestConn
	node string
}

func (c streamPacket) Chains() C.Chain { return C.Chain{c.node} }

func TestStreamUDPProvenBudgetAndFallback(t *testing.T) {
	for _, pin := range []bool{false, true} {
		t.Run(map[bool]string{false: "ranked", true: "cached"}[pin], func(t *testing.T) {
			var attempts []string
			var budget time.Duration
			proxy := func(name string) C.Proxy {
				return smartUDPTestProxy{name: name, udp: true, listen: func(ctx context.Context) (C.PacketConn, error) {
					attempts = append(attempts, name)
					if name == "fast" {
						end, _ := ctx.Deadline()
						budget = time.Until(end)
						return nil, context.DeadlineExceeded
					}
					return streamPacket{node: name}, nil
				}}
			}
			all := []C.Proxy{proxy("fast"), proxy("unknown"), proxy("reply")}
			s := smartUDPTestGroup(t, all...)
			m := &C.Metadata{NetWork: C.UDP, Host: "video.googlevideo.com", DstPort: 443}
			s.selectCandidates(m, all, false)
			target := scoreTarget(m)
			k := smart.FormatDBKey(smart.KeyTypeStats, s.configName, s.Name(), target, "fast")
			s.store.GetOrCreateAtomicRecord(k, s.Name(), s.configName, target, "fast").SetConnectTime(44)
			if pin {
				s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), all[:1])
			}
			now := time.Now()
			s.streams().Set(streamKey{streamScope(m), "fast", C.UDP}, streamStatus{fastUntil: now.Add(time.Minute)})
			s.streams().Set(streamKey{streamScope(m), "reply", C.UDP}, streamStatus{replyUntil: now.Add(time.Minute)})
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			pc, err := s.ListenPacketContext(ctx, m)
			if pc != nil {
				defer pc.Close()
			}
			require.NoError(t, err)
			require.Greater(t, budget, 400*time.Millisecond)
			require.Equal(t, []string{"fast", "reply"}, attempts)
		})
	}
}

func TestStreamDialDistribution(t *testing.T) {
	now := time.Now()
	s := smartUDPTestGroup(t)
	key := streamKey{"googlevideo.com", "id", C.UDP}
	first := int64(300)
	d := &smartDelivery{stream: key.scope, EndpointID: key.id, Network: "udp", started: now.Add(-time.Minute), Outcome: "response", FirstResponseMS: &first, Downloaded: 15 << 20, SustainedRate: 2 << 20}
	for _, ms := range []int64{186, 194, 202, 355} {
		d.udpDialMS = ms
		s.streamResult(d, now)
	}
	v, _ := s.streams().Get(key)
	require.Equal(t, 710*time.Millisecond, v.udpFloor(now))
	d.udpDialMS = 2000
	s.streamResult(d, now)
	next, _ := s.streams().Get(key)
	require.Equal(t, 1200*time.Millisecond, next.udpFloor(now))
	require.Equal(t, 710*time.Millisecond, v.udpFloor(now))
	require.Zero(t, v.udpFloor(now.Add(streamMemory)))
	v.issue(now, now)
	require.Zero(t, v.udpFloor(now))
	require.Equal(t, 150*time.Millisecond, streamDialBudget(220*time.Millisecond, 450*time.Millisecond, 300*time.Millisecond, 10))
	require.Equal(t, 450*time.Millisecond, streamDialBudget(220*time.Millisecond, 450*time.Millisecond, 2*time.Second, 10))
	require.Equal(t, 200*time.Millisecond, streamDialBudget(220*time.Millisecond, 0, 2*time.Second, 10))
}

func TestStreamConcurrentBackups(t *testing.T) {
	a, b := smartUDPTestProxy{name: "a", udp: true}, smartUDPTestProxy{name: "b", udp: true}
	all := []C.Proxy{a, b}
	s := smartUDPTestGroup(t, all...)
	now := time.Now()
	picks := make(chan string, 2)
	for i := 0; i < 2; i++ {
		go func() {
			p, _ := s.takeMediaBackup("scope", append([]C.Proxy(nil), all...), now, nil)
			picks <- p.Name()
		}()
	}
	require.NotEqual(t, <-picks, <-picks)
	s.streams().Set(streamKey{"scope", "a", C.UDP}, streamStatus{until: now.Add(time.Minute)})
	p, _ := s.takeMediaBackup("scope", append([]C.Proxy(nil), all...), now, nil)
	require.Equal(t, "b", p.Name())
	p, _ = s.takeMediaBackup("scope", all[:1], now, nil)
	require.Equal(t, "a", p.Name())
}

func TestStreamAuditFilteredWinner(t *testing.T) {
	a, b, c := contractEchoProxy(t, "native"), contractEchoProxy(t, "blocked"), contractEchoProxy(t, "other")
	all := []C.Proxy{a, b, c}
	s := newTCPContractGroup(t, all...)
	m := fallbackMetadata()
	m.SmartBusiness = "YouTube"
	m.Host = "r1.googlevideo.com"
	now := time.Now()
	for _, p := range all[1:] {
		s.streams().Set(streamKey{streamScope(m), p.Name(), C.TCP}, streamStatus{fastUntil: now.Add(time.Minute)})
	}
	s.store.UpdateHostStatus(s.Name(), s.configName, m.SmartTarget, m, b.Name(), 1, 5, true, true, 1, time.Minute)
	audit := s.mediaAudit(m, all, all[:2], all[:1], now)
	_, changed := s.preferStreamAudited(m, all[:2], all[:1], true, audit)
	require.False(t, changed)
	require.Equal(t, "target_blocked", audit.reasons[b.Name()])
	require.Equal(t, "outside_pool", audit.reasons[c.Name()])
	require.Equal(t, 1., audit.scores[b.Name()])
}

func TestStreamPendingAliasAndRecovery(t *testing.T) {
	a := adaptiveExit{smartUDPTestProxy{name: "a", udp: true}, "one", "", 10}
	alias := adaptiveExit{smartUDPTestProxy{name: "alias", udp: true}, "one", "", 10}
	b := adaptiveExit{smartUDPTestProxy{name: "b", udp: true}, "two", "", 10}
	all := []C.Proxy{a, alias, b}
	s := smartUDPTestGroup(t, all...)
	m := &C.Metadata{Host: "v.googlevideo.com", NetWork: C.UDP, DstPort: 443}
	now := time.Now()
	backups := s.streamBackups(m, all, all[1:], a)
	requireDeliveryPaths(t, all[2:], backups)
	_, _ = s.takeMediaBackup(streamScope(m), backups, now, nil)
	requireDeliveryPaths(t, all[:2], s.streamCandidates(m, all, all, now.Add(time.Second)))
	requireDeliveryPaths(t, all[2:], s.streamCandidates(m, all, all[2:], now.Add(time.Second)))
	requireDeliveryPaths(t, all, s.streamCandidates(m, all, all, now.Add(3*time.Second)))
}
