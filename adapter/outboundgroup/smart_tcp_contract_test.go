package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func tcpContractExit(name string, dial func(context.Context, *C.Metadata) (C.Conn, error)) smartTCPTestProxy {
	return smartTCPTestProxy{smartUDPTestProxy: smartUDPTestProxy{name: name}, dial: dial}
}

var tcpContractSequence atomic.Uint64

func newTCPContractGroup(t *testing.T, members ...C.Proxy) *Smart {
	t.Helper()
	s := smartUDPTestGroup(t, members...)
	s.configName = fmt.Sprintf("tcp-contract-%d", tcpContractSequence.Add(1))
	return s
}

func tcpContractConn(name string) C.Conn {
	client, peer := net.Pipe()
	go func() {
		defer peer.Close()
		_, _ = io.WriteString(peer, name)
	}()
	return outbound.NewConn(client, outbound.NewBase(outbound.BaseOption{Name: name, Type: C.Compatible}))
}

func requireTCPContractPayload(t *testing.T, conn C.Conn, name string) {
	t.Helper()
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
	data, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, name, string(data))
}

func TestSmartTCPHistoryDoesNotCutOffViableDial(t *testing.T) {
	p := tcpContractExit("working", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		timer := time.NewTimer(75 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return tcpContractConn("working"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	s := newTCPContractGroup(t, p)
	metadata := auditMetadata()
	target := metadata.SmartTarget
	key := smart.FormatDBKey(smart.KeyTypeStats, s.configName, s.Name(), target, p.Name())
	s.store.GetOrCreateAtomicRecord(key, s.Name(), s.configName, target, p.Name()).SetConnectTime(4)
	ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()
	conn, err := s.DialContext(ctx, metadata)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, p.Name())
}

func TestSmartTCPStaggerKeepsEarlyCandidateAndClosesLateConn(t *testing.T) {
	backupStarted := make(chan struct{})
	lateClosed := make(chan error, 1)
	first := tcpContractExit("first", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		select {
		case <-backupStarted:
			return tcpContractConn("first"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	second := tcpContractExit("second", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		close(backupStarted)
		<-ctx.Done()
		conn, peer := net.Pipe()
		go func() {
			defer peer.Close()
			_ = peer.SetReadDeadline(time.Now().Add(time.Second))
			_, err := peer.Read(make([]byte, 1))
			lateClosed <- err
		}()
		return outbound.NewConn(conn, outbound.NewBase(outbound.BaseOption{})), nil
	})
	s := newTCPContractGroup(t, first, second)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	conn, err := s.DialContext(ctx, auditMetadata())
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, first.Name())
	select {
	case err := <-lateClosed:
		require.ErrorIs(t, err, io.EOF)
	case <-ctx.Done():
		t.Fatal("late connection was left open")
	}
}

func TestSmartTCPPreservesAttemptErrorsAndStopsOnRequestError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		stop bool
	}{
		{"transport", syscall.ECONNRESET, false},
		{"request", resolver.ErrIPVersion, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := tcpContractExit("first", func(context.Context, *C.Metadata) (C.Conn, error) { return nil, tc.err })
			var secondCalls atomic.Int32
			second := tcpContractExit("second", func(context.Context, *C.Metadata) (C.Conn, error) {
				secondCalls.Add(1)
				return nil, syscall.ECONNREFUSED
			})
			s := newTCPContractGroup(t, first, second)
			_, err := s.DialContext(t.Context(), auditMetadata())
			require.ErrorIs(t, err, tc.err)
			if tc.stop {
				require.Zero(t, secondCalls.Load())
			} else {
				require.ErrorIs(t, err, syscall.ECONNREFUSED)
				require.EqualValues(t, 1, secondCalls.Load())
			}
		})
	}
}

type tcpPriorityContractExit struct {
	smartRecoveryTestProxy
	history []C.DelayHistory
}

func (p *tcpPriorityContractExit) DelayHistoryForTestUrl(string) []C.DelayHistory { return p.history }

func TestSmartTCPPriorityRecoveryAndFallback(t *testing.T) {
	for _, mode := range []string{"recovers", "fails", "manual", "periodic", "recent-outage"} {
		t.Run(mode, func(t *testing.T) {
			var higherDials atomic.Int32
			higher := &tcpPriorityContractExit{smartRecoveryTestProxy: smartRecoveryTestProxy{
				smartTCPTestProxy: tcpContractExit("higher", func(context.Context, *C.Metadata) (C.Conn, error) {
					higherDials.Add(1)
					if mode == "fails" {
						return nil, syscall.ECONNREFUSED
					}
					return tcpContractConn("higher"), nil
				}),
			}}
			lower := tcpContractExit("lower", func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("lower"), nil })
			s := newTCPContractGroup(t, higher, lower)
			s.applyPolicyPriority("higher:3")
			metadata := auditMetadata()
			key := s.unwrapKey(metadata)
			if mode == "periodic" || mode == "recent-outage" {
				at := time.Now().Add(-time.Second)
				require.True(t, s.store.CommitTCPWinner(s.Name(), s.configName, key, nil, lower.Name(), at, map[string]struct{}{higher.Name(): {}}))
				if mode == "periodic" {
					s.priorityRecheckInterval = 500 * time.Millisecond
				} else {
					higher.history = []C.DelayHistory{{Time: time.Now(), Delay: 0}}
				}
			} else {
				conn, err := s.DialContext(t.Context(), metadata)
				require.NoError(t, err)
				requireTCPContractPayload(t, conn, "lower")
			}
			if mode == "manual" {
				s.ForceSet(lower.Name())
			}
			higher.alive.Store(true)
			conn, err := s.DialContext(t.Context(), auditMetadata())
			require.NoError(t, err)
			want := "higher"
			if mode == "fails" || mode == "manual" {
				want = "lower"
			}
			requireTCPContractPayload(t, conn, want)
			entry, _ := s.store.GetUnwrapEntry(s.Name(), s.configName, key)
			require.Equal(t, []string{want}, entry.Proxies)
			if mode == "fails" || mode == "manual" {
				conn, err = s.DialContext(t.Context(), auditMetadata())
				require.NoError(t, err)
				requireTCPContractPayload(t, conn, want)
			}
			if mode == "manual" {
				require.Zero(t, higherDials.Load())
			} else {
				require.EqualValues(t, 1, higherDials.Load())
			}
		})
	}
}

func TestSmartTCPPriorityPreservesTierCoverage(t *testing.T) {
	lower := tcpContractExit("lower", nil)
	middle := tcpContractExit("middle", nil)
	members := []C.Proxy{lower, middle}
	for i := 0; i < maxSelected*2; i++ {
		members = append(members, tcpContractExit(fmt.Sprintf("higher-%02d", i), nil))
	}
	s := newTCPContractGroup(t, members...)
	s.applyPolicyPriority("higher:3;middle:2")
	metadata := auditMetadata()
	require.True(t, s.store.CommitTCPWinner(s.Name(), s.configName, s.unwrapKey(metadata), nil, lower.Name(), time.Now(), nil))
	selected, _, _, _, priority := s.selectCandidates(metadata, s.GetProxies(false), true)
	require.True(t, priority.reselect)
	require.Len(t, selected, maxSelected)
	require.Equal(t, middle.Name(), selected[len(selected)-2].Name())
	require.Equal(t, lower.Name(), selected[len(selected)-1].Name())
}

func TestSmartTCPLateSuccessCannotReplaceNewWinner(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	first := tcpContractExit("first", func(context.Context, *C.Metadata) (C.Conn, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return tcpContractConn("first"), nil
	})
	replacement := tcpContractExit("replacement", func(context.Context, *C.Metadata) (C.Conn, error) {
		return tcpContractConn("replacement"), nil
	})
	s := newTCPContractGroup(t, first, replacement)
	metadata := auditMetadata()
	key := s.unwrapKey(metadata)
	s.store.StoreUnwrapResult(s.Name(), s.configName, key, []C.Proxy{first})
	type result struct {
		conn C.Conn
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := s.DialContext(t.Context(), auditMetadata())
		done <- result{conn, err}
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("original candidate never started")
	}
	current, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.True(t, s.store.CommitTCPWinner(s.Name(), s.configName, key, current, replacement.Name(), time.Now(), nil))
	close(release)
	res := <-done
	require.NoError(t, res.err)
	requireTCPContractPayload(t, res.conn, first.Name())
	winner, _ := s.store.GetUnwrapResult(s.Name(), s.configName, key)
	require.Equal(t, []string{replacement.Name()}, winner)
}

type tcpRecoveryProbeExit struct {
	smartPreviewFixture
	err error
}

func (p *tcpRecoveryProbeExit) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	p.checks.Add(1)
	return 0, p.err
}

func TestSmartRecoveryPreviewNeedsDefiniteOrdinaryFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		wantPreview bool
	}{
		{"refused", syscall.ECONNREFUSED, true},
		{"status-mismatch", nil, true},
		{"reset", syscall.ECONNRESET, false},
		{"mixed", errors.Join(syscall.ECONNREFUSED, syscall.ECONNRESET), false},
		{"attempt-deadline", context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const url = "http://health.example/"
			primary := tcpContractExit("primary", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
			stale := &tcpRecoveryProbeExit{err: tc.err}
			stale.name = "stale"
			stale.historyURL = url
			stale.measure = func(context.Context) bool { return true }
			stale.dial = func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("stale"), nil }
			s := newTCPContractGroup(t, primary, stale)
			s.testUrl, s.testTimeout = url, 200
			start, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer stop()
			_, err := s.DialContext(start, auditMetadata())
			require.ErrorIs(t, err, context.DeadlineExceeded)
			s.waitForHealthRecovery()
			ctx, cancel := context.WithTimeout(t.Context(), 160*time.Millisecond)
			defer cancel()
			conn, err := s.DialContext(ctx, auditMetadata())
			s.waitForHealthRecovery()
			if tc.wantPreview {
				require.NoError(t, err)
				requireTCPContractPayload(t, conn, "stale")
				require.EqualValues(t, 1, stale.previews.Load())
				require.EqualValues(t, 1, stale.published.Load())
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Zero(t, stale.previews.Load())
				require.Zero(t, stale.published.Load())
			}
			require.GreaterOrEqual(t, stale.checks.Load(), int32(1))
		})
	}
}

func TestSmartRecoveryPreviewRevokesPendingWorkAfterMemberReplacement(t *testing.T) {
	const url = "http://health.example/"
	primary := tcpContractExit("primary", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	makeStale := func() *tcpRecoveryProbeExit {
		p := &tcpRecoveryProbeExit{err: syscall.ECONNREFUSED}
		p.name, p.historyURL = "stale", url
		p.measure = func(context.Context) bool { return true }
		p.dial = func(context.Context, *C.Metadata) (C.Conn, error) { return tcpContractConn("stale"), nil }
		return p
	}
	stale, replacement := makeStale(), makeStale()
	s := newTCPContractGroup(t, primary, stale)
	s.testUrl, s.testTimeout = url, 200
	dial := func(timeout time.Duration) (C.Conn, error) {
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		return s.DialContext(ctx, auditMetadata())
	}
	_, err := dial(20 * time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	s.waitForHealthRecovery()
	oldEpisode := s.recoveryEpisode
	require.NotNil(t, oldEpisode.pending)
	s.getProxiesMutex.Lock()
	s.providerProxies = []C.Proxy{primary, replacement}
	s.getProxiesMutex.Unlock()
	_, err = dial(120 * time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	s.waitForHealthRecovery()
	require.Zero(t, stale.previews.Load())
	require.Zero(t, replacement.previews.Load())
	require.NotSame(t, oldEpisode, s.recoveryEpisode)
	require.EqualValues(t, 1, replacement.checks.Load())
	conn, err := dial(160 * time.Millisecond)
	require.NoError(t, err)
	requireTCPContractPayload(t, conn, "stale")
	s.waitForHealthRecovery()
	require.EqualValues(t, 1, replacement.previews.Load())
}
