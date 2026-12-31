package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"github.com/stretchr/testify/require"
)

func withSmartReward(t *testing.T, s *Smart, network C.NetWork, evidence bool) *C.Metadata {
	t.Helper()
	store := smartexternal.Default
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	t.Cleanup(func() { C.SetHomeDir(home); store.ResetConfiguration(); _, _ = store.ReloadPolicy() })
	require.NoError(t, os.WriteFile(C.Path.Resolve("smart-external-rewards-applied.json"), []byte("true"), 0600))
	_, err := store.ReloadPolicy()
	require.NoError(t, err)
	store.ResetConfiguration()
	s.preserveActiveConnections = true
	m := auditMetadata()
	m.NetWork = network
	m.Type = C.TUN
	m.SrcIP = netip.MustParseAddr("192.0.2.3")
	m.ObservationConfigurationID = store.Identity().ConfigurationID
	now := time.Now()
	p := smartexternal.Snapshot{Identity: store.Identity(), SchemaVersion: 1, Revision: 1, Mode: "apply", Model: smartexternal.RelativeModel, AsOf: now,
		RequestPolicy: &smartexternal.RequestPolicy{Version: smartexternal.RequestPolicyVersion, DefaultFactor: .5, Rules: []smartexternal.RequestRule{{Host: m.Host, Match: "exact", Purpose: "latency", Factor: .5}}}}
	if evidence {
		p.Entries = []smartexternal.Entry{{ID: "sample", Service: "download", SourceIP: m.SrcIP.String(), Network: network.String(), AddressFamily: "unknown", Hosts: []string{"file.example.org"}, Chains: []string{"B", s.Name()}, RawPoints: .8, Points: .8, EvidenceKind: "unclassified_sustained", EvidenceStart: now, EvidenceAt: now, ExpiresAt: now.Add(smartexternal.Lifetime)}}
	}
	require.NoError(t, store.Replace(p, now))
	return m
}

func smartLogRecord(t *testing.T, events <-chan log.Event, prefix, config string, dest any) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case e := <-events:
			data, ok := strings.CutPrefix(e.Payload, "["+prefix+"] ")
			if ok && strings.Contains(data, config) {
				require.NoError(t, json.Unmarshal([]byte(data), dest))
				return
			}
		case <-deadline:
			t.Fatalf("未收到 %s", prefix)
		}
	}
}

func TestSmartFeedbackTCPFallbackAndHedge(t *testing.T) {
	for _, tc := range []struct{ mode, winner, reason string }{
		{"late", "B", ""}, {"error", "A", "preferred_error"}, {"stuck", "A", "preferred_race_lost"}, {"wrong-chain", "A", "preferred_chain_mismatch"}, {"stale", "A", "preferred_stale"},
	} {
		tc := tc
		t.Run(tc.mode, func(t *testing.T) {
			var calls atomic.Int32
			launched := make(chan struct{})
			a := tcpContractExit("A", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				close(launched)
				if tc.mode == "late" {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return tcpContractConn("A"), nil
			})
			b := tcpContractExit("B", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				calls.Add(1)
				switch tc.mode {
				case "late":
					select {
					case <-launched:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				case "stuck":
					<-ctx.Done()
					return nil, ctx.Err()
				case "error":
					return nil, errors.New("rejected")
				case "wrong-chain":
					return tcpContractConn("unexpected"), nil
				case "stale":
					smartexternal.Default.ResetConfiguration()
				}
				return tcpContractConn("B"), nil
			})
			s := newTCPContractGroup(t, a, b)
			m := withSmartReward(t, s, C.TCP, true)
			key := smart.FormatDBKey(smart.KeyTypeStats, s.configName, s.Name(), m.SmartTarget, "B")
			s.store.GetOrCreateAtomicRecord(key, s.Name(), s.configName, m.SmartTarget, "B").SetConnectTime(10)
			events := log.Subscribe()
			defer log.UnSubscribe(events)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			conn, err := s.DialContext(smartexternal.WithRequest(ctx), m)
			require.NoError(t, err)
			requireTCPContractPayload(t, conn, tc.winner)
			var d smartexternal.Decision
			smartLogRecord(t, events, "SmartExternalReward", m.ObservationConfigurationID, &d)
			require.Equal(t, tc.winner, d.Chains[0])
			require.Equal(t, int32(1), calls.Load())
			cmp := d.SelectionComparison
			require.NotNil(t, cmp)
			require.NotNil(t, cmp.SelectionElapsedMillis)
			require.Equal(t, "B", cmp.PreferredNode)
			require.Equal(t, tc.reason, cmp.FallbackReason)
			require.NotNil(t, cmp.PreferredEvidence)
			require.Equal(t, "sample", cmp.PreferredEvidence.EntryID)
			require.InDelta(t, .2, cmp.PreferredEvidence.EffectivePoints, .01)
			require.Equal(t, tc.mode != "stuck", cmp.PreferredAttemptMillis != nil)
			require.Equal(t, "latency", d.RequestPurpose)
			winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(m))
			if tc.winner == "B" {
				require.True(t, d.Applied)
				require.Empty(t, winner)
			} else {
				require.False(t, d.Applied)
				require.Equal(t, []string{"A"}, winner)
				require.Equal(t, "preferred_dial_fallback", d.WinnerRecheck)
				require.NotNil(t, cmp.FallbackElapsedMillis)
				require.LessOrEqual(t, *cmp.FallbackElapsedMillis, *cmp.SelectionElapsedMillis)
			}
		})
	}
}

func TestSmartFeedbackRealTCPDelivery(t *testing.T) {
	old := statistic.SmartTrafficObservationEnabled()
	statistic.SetSmartTrafficObservation(true)
	defer statistic.SetSmartTrafficObservation(old)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	server := make(chan error, 1)
	go func() {
		c, err := listener.Accept()
		if err == nil {
			defer c.Close()
			_, err = io.WriteString(c, "payload")
		}
		server <- err
	}()
	a := tcpContractExit("A", func(context.Context, *C.Metadata) (C.Conn, error) { return nil, errors.New("unexpected fallback") })
	b := tcpContractExit("B", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		c, err := new(net.Dialer).DialContext(ctx, "tcp4", listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return outbound.NewConn(c, outbound.NewBase(outbound.BaseOption{Name: "B", Type: C.Compatible})), nil
	})
	s := newTCPContractGroup(t, a, b)
	m := withSmartReward(t, s, C.TCP, true)
	events := log.Subscribe()
	defer log.UnSubscribe(events)
	conn, err := s.DialContext(smartexternal.WithRequest(t.Context()), m)
	require.NoError(t, err)
	tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, 0, true)
	defer tracker.Close()
	require.NoError(t, tracker.SetReadDeadline(time.Now().Add(time.Second)))
	data, err := io.ReadAll(tracker)
	require.NoError(t, err)
	require.Equal(t, "payload", string(data))
	require.NoError(t, <-server)
	require.Empty(t, s.feedback.summary())
	_ = tracker.Close()
	_ = tracker.Close()
	var d smartexternal.Decision
	smartLogRecord(t, events, "SmartExternalReward", m.ObservationConfigurationID, &d)
	var result smartDelivery
	smartLogRecord(t, events, "SmartDecision", m.ObservationConfigurationID, &result)
	require.Equal(t, d.FlowID, result.FlowID)
	require.NotEmpty(t, result.FlowID)
	require.Equal(t, tracker.ID(), result.TrackerID)
	require.Equal(t, "B", result.Node)
	require.Equal(t, "response", result.Outcome)
	require.NotNil(t, result.FirstResponseMS)
	require.Zero(t, result.SustainedRate)
	stats := s.feedback.summary()["tcp/latency"]
	require.EqualValues(t, 1, stats.Reward.Responses)
	require.Zero(t, stats.Native.Responses)
}

func TestSmartFeedbackUDPDelivery(t *testing.T) {
	for _, mode := range []string{"response", "no-reply", "mixed", "fallback"} {
		t.Run(mode, func(t *testing.T) {
			peer, err := net.ListenPacket("udp4", "127.0.0.1:0")
			require.NoError(t, err)
			defer peer.Close()
			require.NoError(t, peer.SetDeadline(time.Now().Add(time.Second)))
			makeProxy := func(name string) smartUDPTestProxy {
				return smartUDPTestProxy{name: name, udp: true, listen: func(context.Context) (C.PacketConn, error) {
					if name == "B" && mode == "fallback" {
						return nil, errors.New("rejected")
					}
					sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
					if err != nil {
						return nil, err
					}
					return outbound.NewPacketConn(sock, outbound.NewBase(outbound.BaseOption{Name: name, Type: C.Compatible, UDP: true})), nil
				}}
			}
			s := newTCPContractGroup(t, makeProxy("A"), makeProxy("B"))
			m := withSmartReward(t, s, C.UDP, true)
			pc, err := s.ListenPacketContext(smartexternal.WithRequest(t.Context()), m)
			require.NoError(t, err)
			tracker := statistic.NewUDPTracker(pc, statistic.DefaultManager, m, nil, 0, 0, true)
			defer tracker.Close()
			require.NoError(t, tracker.SetDeadline(time.Now().Add(time.Second)))
			_, err = tracker.WriteTo([]byte("request"), peer.LocalAddr())
			require.NoError(t, err)
			if mode != "no-reply" {
				buf := make([]byte, 32)
				n, addr, err := peer.ReadFrom(buf)
				require.NoError(t, err)
				_, err = peer.WriteTo(buf[:n], addr)
				require.NoError(t, err)
				n, _, err = tracker.ReadFrom(buf)
				require.NoError(t, err)
				require.Equal(t, "request", string(buf[:n]))
			}
			if mode == "mixed" {
				other, err := net.ListenPacket("udp4", "127.0.0.1:0")
				require.NoError(t, err)
				defer other.Close()
				_, err = tracker.WriteTo([]byte("mixed"), other.LocalAddr())
				require.NoError(t, err)
			}
			_ = tracker.Close()
			stats := s.feedback.summary()["udp/latency"]
			switch mode {
			case "response":
				require.EqualValues(t, 1, stats.Reward.Responses)
			case "fallback":
				require.EqualValues(t, 1, stats.Fallback.Responses)
			default:
				require.Empty(t, s.feedback.summary())
			}
		})
	}
}

func TestSmartTrialAvoidanceOnlyAfterConfirmedFallback(t *testing.T) {
	for _, test := range []struct {
		name     string
		err      error
		attempts int32
	}{
		{"transport", errors.New("rejected"), 2}, {"timeout", os.ErrDeadlineExceeded, 3}, {"canceled", context.Canceled, 3},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			a := tcpContractExit("A", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("A"), nil })
			b := tcpContractExit("B", func(context.Context, *C.Metadata) (C.Conn, error) { calls.Add(1); return nil, test.err })
			s := newTCPContractGroup(t, a, b)
			m := withSmartReward(t, s, C.TCP, false)
			for i := 0; i < 30; i++ {
				conn, err := s.DialContext(smartexternal.WithRequest(t.Context()), m.Clone())
				require.NoError(t, err)
				requireTCPContractPayload(t, conn, "A")
			}
			require.Equal(t, test.attempts, calls.Load())
		})
	}
}

func TestSmartFeedbackChangesNextDecision(t *testing.T) {
	a := tcpContractExit("A", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("A"), nil })
	b := tcpContractExit("B", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("B"), nil })
	s := newTCPContractGroup(t, a, b)
	m := withSmartReward(t, s, C.TCP, true)
	s.applyPolicyPriority("A:1.15")
	choose := func(want string) {
		conn, err := s.DialContext(smartexternal.WithRequest(t.Context()), m.Clone())
		require.NoError(t, err)
		requireTCPContractPayload(t, conn, want)
	}
	choose("A")
	s.prioritySortOnly = true
	choose("B")
	for i := 0; i < feedbackSamples; i++ {
		for route, latency := range map[string]int64{"native": 50, "relative_advantage": 100} {
			s.feedback.record(&smartDelivery{ConfigurationID: m.ObservationConfigurationID, Network: "tcp", Purpose: "latency", Route: route, Outcome: "response", FirstResponseMS: &latency})
		}
	}
	choose("A")
}

func TestSmartObservationDoesNotRequirePublisher(t *testing.T) {
	old := statistic.SmartTrafficObservationEnabled()
	statistic.SetSmartTrafficObservation(true)
	defer statistic.SetSmartTrafficObservation(old)
	a := tcpContractExit("A", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("A"), nil })
	s := newTCPContractGroup(t, a)
	m := auditMetadata()
	m.Type = C.TUN
	m.ObservationConfigurationID = smartexternal.Default.Identity().ConfigurationID
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	tracker := statistic.NewTCPTracker(conn, statistic.DefaultManager, m, nil, 0, 0, true)
	requireTCPContractPayload(t, tracker, "A")
	stats := s.feedback.summary()["tcp/"+smartRequestPurpose(m)]
	require.EqualValues(t, 1, stats.Native.Responses)
	require.Zero(t, stats.Reward.Responses)
}

func TestSmartFeedbackCalibration(t *testing.T) {
	var feedback smartFeedback
	config := smartexternal.Default.Identity().ConfigurationID
	sample := func(route string, ms int64) {
		feedback.record(&smartDelivery{ConfigurationID: config, Network: "tcp", Purpose: "latency", Route: route, Outcome: "response", FirstResponseMS: &ms})
	}
	for i := 0; i < 19; i++ {
		sample("native", 50)
		sample("trial", 100)
		sample("relative_advantage", 110)
	}
	baseline := smartCalibration{TrialInterval: 10, HeadStartFactor: 1, RewardFactor: 1}
	require.Equal(t, baseline, feedback.calibration(config, "tcp", "latency"))
	sample("native", 50)
	sample("trial", 100)
	sample("relative_advantage", 110)
	require.Equal(t, smartCalibration{TrialInterval: 20, HeadStartFactor: .5, RewardFactor: .5}, feedback.calibration(config, "tcp", "latency"))
	require.Equal(t, baseline, feedback.calibration(config, "udp", "latency"))
	require.Equal(t, baseline, feedback.calibration(config, "tcp", "media"))
	require.Equal(t, baseline, feedback.calibration("different", "tcp", "latency"))
	b := feedback.summary()["tcp/latency"]
	require.Equal(t, baseline, b.factors("latency", time.Now().Add(2*feedbackLifetime)))
	b.Trial.LatencyMS = 15
	require.EqualValues(t, 5, b.factors("latency", time.Now()).TrialInterval)
	var d smartDelivery
	d.sample(1e9, false)
	d.sample(0, true)
	d.sample(1024, false)
	require.Zero(t, d.windows)
	d.sample(2048, false)
	require.Equal(t, 1, d.windows)
	require.Equal(t, float64(1024), d.rateSum)
}

func TestSmartTrialScheduleReceipt(t *testing.T) {
	s := newTCPContractGroup(t, contractEchoProxy(t, "A"), contractEchoProxy(t, "B"))
	m := withSmartReward(t, s, C.TCP, false)
	q := smartexternal.RequestScope(t.Context(), m, s.Name())
	for i := 0; i < 9; i++ {
		smartexternal.Default.Selection(t.Context(), q, time.Now())
	}
	events := log.Subscribe()
	defer log.UnSubscribe(events)
	conn, err := s.DialContext(t.Context(), m)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "B")
	var d smartexternal.Decision
	smartLogRecord(t, events, "SmartExternalReward", m.ObservationConfigurationID, &d)
	cmp := d.SelectionComparison
	require.NotNil(t, cmp)
	require.True(t, cmp.Trial)
	require.NotNil(t, cmp.TCPWait)
	require.EqualValues(t, 2000, cmp.TCPWait.HeadStartMS)
	require.NotNil(t, cmp.Weights)
	require.Equal(t, 2, cmp.Weights.Candidates)
	require.Equal(t, 1, cmp.Weights.NativeFirstWeightedRank)
	require.Equal(t, "A", cmp.Weights.BeforeRepeatFirst)
}

func TestDeliveryCandidateObservation(t *testing.T) {
	old := statistic.SmartTrafficObservationEnabled()
	defer statistic.SetSmartTrafficObservation(old)
	a, b := contractEchoProxy(t, "original"), contractEchoProxy(t, "replacement")
	all := []C.Proxy{a, b}
	s := newTCPContractGroup(t, all...)
	now := time.Now()
	statistic.SetSmartTrafficObservation(false)
	require.Nil(t, s.sampleDeliveryAudit(all, all[:1], now))
	statistic.SetSmartTrafficObservation(true)
	audit := s.sampleDeliveryAudit(all, all[:1], now)
	require.NotNil(t, audit)
	require.Nil(t, s.sampleDeliveryAudit(all, all[:1], now.Add(time.Minute)))
	events := log.Subscribe()
	defer log.UnSubscribe(events)
	audit.record(a.Name(), &serviceHistory{lastReply: now.Add(-time.Minute)}, deliveryEstimate{replies: 8}, now)
	audit.log("trace-id", s.Name(), b.Name(), all, all[1:], deliveryPlan{})
	var row map[string]any
	smartLogRecord(t, events, "SmartDecision", "trace-id", &row)
	require.Equal(t, "smart_delivery_candidate", row["event"])
	require.Equal(t, "replaced", row["route"])
	fields := row["candidate_audit"].(map[string]any)
	require.EqualValues(t, 60, fields["reply_age_s"])
	require.EqualValues(t, 1, fields["native_rank"])
	require.EqualValues(t, 0, fields["planned_rank"])
	require.NotContains(t, row, "destination")
}
