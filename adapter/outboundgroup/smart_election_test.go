package outboundgroup

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

type electionOutcome struct {
	flight *smartElection
	retry  bool
	err    error
}

func electionLeader(t *testing.T) (*Smart, *C.Metadata, []C.Proxy, *smartElection) {
	t.Helper()
	makeExit := func(name string) C.Proxy {
		return tcpContractExit(name, func(context.Context, *C.Metadata) (C.Conn, error) {
			return tcpContractConn(name), nil
		})
	}
	s := newTCPContractGroup(t, makeExit("first"), makeExit("second"))
	metadata := auditMetadata()
	metadata.Type = C.TUN
	members := s.GetProxies(false)
	s.noteElectionFailure(metadata, members)
	flight, retry, err := s.beginElection(context.Background(), metadata, members)
	require.NoError(t, err)
	require.False(t, retry)
	require.NotNil(t, flight)
	return s, metadata, members, flight
}

func electionState(t *testing.T, s *Smart, key smartFloodKey) *smartElectionState {
	t.Helper()
	s.elections.mu.Lock()
	defer s.elections.mu.Unlock()
	return s.elections.currentLocked(key)
}

func waitElectionState(t *testing.T, s *Smart, key smartFloodKey, ready func(*smartElectionState) bool) *smartElectionState {
	t.Helper()
	var found *smartElectionState
	require.Eventually(t, func() bool {
		s.elections.mu.Lock()
		defer s.elections.mu.Unlock()
		state := s.elections.currentLocked(key)
		if state == nil || !ready(state) {
			return false
		}
		found = state
		return true
	}, time.Second, time.Millisecond)
	return found
}

func TestSmartElectionConcurrentDelivery(t *testing.T) {
	for _, mode := range []string{"healthy", "recovery"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			const requests = 16
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var aCalls, bCalls atomic.Int32
			gate := make(chan struct{})
			first := tcpContractExit("A", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				aCalls.Add(1)
				if mode == "healthy" {
					select {
					case <-gate:
						return tcpContractConn("A"), nil
					case <-ctx.Done():
					}
				} else {
					<-ctx.Done()
				}
				return nil, ctx.Err()
			})
			second := tcpContractExit("B", func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
				bCalls.Add(1)
				select {
				case <-gate:
					return tcpContractConn("B"), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			s := newTCPContractGroup(t, first, second)
			m := auditMetadata()
			m.Type = C.TUN
			if mode == "recovery" {
				s.noteElectionFailure(m, s.GetProxies(false))
			}
			results := make(chan smartRecoveryDial, requests)
			for i := 0; i < requests; i++ {
				go func() { conn, err := s.DialContext(ctx, m.Clone()); results <- smartRecoveryDial{conn: conn, err: err} }()
			}
			want := "A"
			if mode == "healthy" {
				require.Eventually(t, func() bool { return aCalls.Load() == requests }, time.Second, time.Millisecond)
				require.Nil(t, electionState(t, s, s.floodKey(m)))
			} else {
				waitElectionState(t, s, s.floodKey(m), func(state *smartElectionState) bool {
					return state.waiters == requests-1 && aCalls.Load() == 1 && bCalls.Load() == 1
				})
				want = "B"
			}
			close(gate)
			for i := 0; i < requests; i++ {
				result := <-results
				require.NoError(t, result.err)
				requireTCPContractPayload(t, result.conn, want)
			}
			if mode == "recovery" {
				require.EqualValues(t, 1, aCalls.Load())
				require.EqualValues(t, requests, bCalls.Load())
			}
			t.Logf("%d 个请求独立交付，A 拨号 %d 次，B 拨号 %d 次", requests, aCalls.Load(), bCalls.Load())
		})
	}
}

func TestSmartElectionAbnormalWaitsOnceThenRetriesOnPublish(t *testing.T) {
	s, metadata, members, leader := electionLeader(t)
	key := s.floodKey(metadata)
	outcomes := make(chan electionOutcome, 16)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			flight, retry, err := s.beginElection(context.Background(), metadata.Clone(), members)
			outcomes <- electionOutcome{flight, retry, err}
		}()
	}
	waitElectionState(t, s, key, func(state *smartElectionState) bool { return state.waiters == 16 })
	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(metadata), []C.Proxy{members[1]})
	s.finishElection(leader, true)
	wg.Wait()
	close(outcomes)
	retries, independent := 0, 0
	for outcome := range outcomes {
		require.NoError(t, outcome.err)
		require.Nil(t, outcome.flight)
		if outcome.retry {
			retries++
		} else {
			independent++
		}
	}
	require.EqualValues(t, 16, retries)
	require.Zero(t, independent)
}

func TestSmartElectionWaitIsShortBoundedAndCancelable(t *testing.T) {
	t.Run("short-budget", func(t *testing.T) {
		s, metadata, members, _ := electionLeader(t)
		ctx, cancel := context.WithTimeout(context.Background(), smartElectionMinBudget/2)
		defer cancel()
		start := time.Now()
		flight, retry, err := s.beginElection(ctx, metadata.Clone(), members)
		require.NoError(t, err)
		require.Nil(t, flight)
		require.False(t, retry)
		require.Less(t, time.Since(start), smartElectionMinBudget)
	})
	t.Run("canceled", func(t *testing.T) {
		s, metadata, members, _ := electionLeader(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		start := time.Now()
		_, _, err := s.beginElection(ctx, metadata.Clone(), members)
		require.ErrorIs(t, err, context.Canceled)
		require.Less(t, time.Since(start), smartElectionMinBudget)
	})
	t.Run("bounded-wait", func(t *testing.T) {
		s, metadata, members, _ := electionLeader(t)
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		start := time.Now()
		flight, retry, err := s.beginElection(ctx, metadata.Clone(), members)
		elapsed := time.Since(start)
		require.NoError(t, err)
		require.Nil(t, flight)
		require.False(t, retry)
		require.GreaterOrEqual(t, elapsed, smartElectionWaitLimit/8)
		require.Less(t, elapsed, 120*time.Millisecond)
	})
}

func TestSmartElectionFailedLeaderReleasesWaitersIndependently(t *testing.T) {
	s, metadata, members, leader := electionLeader(t)
	key := s.floodKey(metadata)
	outcomes := make(chan electionOutcome, 3)
	for i := 0; i < 3; i++ {
		go func() {
			flight, retry, err := s.beginElection(context.Background(), metadata.Clone(), members)
			outcomes <- electionOutcome{flight, retry, err}
		}()
	}
	waitElectionState(t, s, key, func(state *smartElectionState) bool { return state.waiters == 3 })
	start := time.Now()
	s.finishElection(leader, false)
	for i := 0; i < 3; i++ {
		outcome := <-outcomes
		require.NoError(t, outcome.err)
		require.Nil(t, outcome.flight)
		require.False(t, outcome.retry)
	}
	// 等待者不会逐个接任 leader，失败后直接独立选路。
	require.Less(t, time.Since(start), smartElectionWaitLimit/2)
}

func TestSmartElectionDropsStateOnMemberGenerationChange(t *testing.T) {
	s, metadata, members, leader := electionLeader(t)
	key := s.floodKey(metadata)
	outcomes := make(chan electionOutcome, 4)
	for i := 0; i < 4; i++ {
		go func() {
			flight, retry, err := s.beginElection(context.Background(), metadata.Clone(), members)
			outcomes <- electionOutcome{flight, retry, err}
		}()
	}
	waitElectionState(t, s, key, func(state *smartElectionState) bool { return state.waiters == 4 })
	replacement := tcpContractExit("replacement", func(context.Context, *C.Metadata) (C.Conn, error) {
		return tcpContractConn("replacement"), nil
	})
	s.getProxiesMutex.Lock()
	s.providerProxies = []C.Proxy{replacement}
	s.getProxiesMutex.Unlock()
	newMembers := s.GetProxies(false)
	// 新成员快照需要自己的失败信号，旧协调不能直接沿用。
	s.noteElectionFailure(metadata, newMembers)
	newLeader, retry, err := s.beginElection(context.Background(), metadata.Clone(), newMembers)
	require.NoError(t, err)
	require.False(t, retry)
	require.NotNil(t, newLeader)
	for i := 0; i < 4; i++ {
		outcome := <-outcomes
		require.NoError(t, outcome.err)
		require.Nil(t, outcome.flight)
		require.False(t, outcome.retry)
	}
	// 旧 leader 的结账必须被换代作废。
	s.finishElection(leader, true)
	state := electionState(t, s, key)
	require.NotNil(t, state)
	require.Equal(t, newLeader, state.leader)
	require.True(t, state.publishedAt.IsZero())
}

func TestSmartElectionDoesNotPropagateCoolingWinner(t *testing.T) {
	makeExit := func(name string) C.Proxy {
		return tcpContractExit(name, func(context.Context, *C.Metadata) (C.Conn, error) {
			return tcpContractConn(name), nil
		})
	}
	s := newTCPContractGroup(t, makeExit("first"), makeExit("second"))
	metadata := auditMetadata()
	metadata.Type = C.TUN
	metadata.Host = "video.googlevideo.com"
	metadata.SmartTarget = "video-target"
	members := s.GetProxies(false)
	s.downloadCooldown = newSmartDownloadCooldown()
	s.noteElectionFailure(metadata, members)
	leader, retry, err := s.beginElection(context.Background(), metadata, members)
	require.NoError(t, err)
	require.False(t, retry)
	require.NotNil(t, leader)

	result := make(chan electionOutcome, 1)
	go func() {
		flight, retry, err := s.beginElection(context.Background(), metadata.Clone(), members)
		result <- electionOutcome{flight, retry, err}
	}()
	waitElectionState(t, s, s.floodKey(metadata), func(state *smartElectionState) bool { return state.waiters == 1 })

	s.store.StoreUnwrapResult(s.Name(), s.configName, s.unwrapKey(metadata), []C.Proxy{members[1]})
	host, _, family := smartexternal.TrafficScope(metadata)
	s.downloadCooldown.GetOrStore(smartDownloadKey{host, family, metadata.DstPort, members[1].Name()}, func() struct{} { return struct{}{} })
	s.finishElection(leader, true)
	outcome := <-result
	require.NoError(t, outcome.err)
	// 冷却中的结果没有发布，等待者不会拿到 retry。
	require.False(t, outcome.retry)
}
