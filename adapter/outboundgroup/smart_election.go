package outboundgroup

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	C "github.com/metacubex/mihomo/constant"
)

const (
	smartElectionWaitLimit = 200 * time.Millisecond
	smartElectionMinBudget = 100 * time.Millisecond
)

// 每个组只保留短期异常目标。等待者不共享连接或调用方的取消信号。显式备援可复用本轮失败。
type smartElections struct {
	mu      sync.Mutex
	entries *lru.LruCache[smartFloodKey, *smartElectionState]
}

type smartElectionState struct {
	members     []C.Proxy
	leader      *smartElection
	publishedAt time.Time
	waiters     int
}

type smartElection struct {
	failure   error
	attempted map[string]bool
	state     *smartElectionState
	done      chan struct{}
	metadata  *C.Metadata
}

func (e *smartElections) currentLocked(key smartFloodKey) *smartElectionState {
	if e.entries == nil {
		return nil
	}
	state, _ := e.entries.Get(key)
	return state
}

func (e *smartElections) storeLocked(key smartFloodKey, state *smartElectionState) {
	if e.entries == nil {
		e.entries = lru.New(lru.WithAge[smartFloodKey, *smartElectionState](int64(floodWindow/time.Second)),
			lru.WithSize[smartFloodKey, *smartElectionState](256),
			lru.WithEvict(func(_ smartFloodKey, old *smartElectionState) {
				if old.leader != nil {
					close(old.leader.done)
					old.leader = nil
				}
			}))
	}
	e.entries.Set(key, state)
}

func (s *Smart) noteElectionFailure(m *C.Metadata, members []C.Proxy) {
	if s.ctx.Err() != nil || !sameRecoveryMembers(s.GetProxies(false), members) {
		return
	}
	e, key := &s.elections, s.floodKey(m)
	e.mu.Lock()
	defer e.mu.Unlock()
	state := e.currentLocked(key)
	if state == nil || !sameRecoveryMembers(state.members, members) {
		if state != nil {
			e.entries.Delete(key)
		}
		state = &smartElectionState{members: members}
	}
	state.publishedAt = time.Time{}
	e.storeLocked(key, state)
}

func (s *Smart) beginElection(ctx context.Context, m *C.Metadata, members []C.Proxy) (*smartElection, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := s.ctx.Err(); err != nil {
		return nil, false, err
	}
	wait := smartElectionWaitLimit
	if deadline, ok := ctx.Deadline(); ok {
		left := time.Until(deadline)
		if left < smartElectionMinBudget {
			return nil, false, nil
		}
		if left/3 < wait {
			wait = left / 3
		}
	}
	e, key := &s.elections, s.floodKey(m)
	batch := s.healthRecoveryBatch.Load()
	abnormal := s.suppressStats.Load() || batch != nil && batch.key == key
	e.mu.Lock()
	state := e.currentLocked(key)
	if state == nil || !sameRecoveryMembers(state.members, members) {
		if state != nil {
			e.entries.Delete(key)
		}
		if !abnormal {
			e.mu.Unlock()
			return nil, false, nil
		}
		state = &smartElectionState{members: members}
		e.storeLocked(key, state)
	}
	if !state.publishedAt.IsZero() {
		e.mu.Unlock()
		return nil, true, nil
	}
	leader := state.leader
	if leader == nil {
		leader = &smartElection{state: state, done: make(chan struct{}), metadata: m}
		state.leader = leader
		e.mu.Unlock()
		return leader, false, nil
	}
	state.waiters++
	e.mu.Unlock()

	// 只等待一轮。失败或预算不足时立即独立拨号，不排队接任 leader。
	timer := time.NewTimer(wait)
	defer timer.Stop()
	var err error
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case <-s.ctx.Done():
		err = s.ctx.Err()
	case <-leader.done:
		if a, _ := ctx.Value(smartAttemptKey{}).(*smartAttempts); a != nil && a.owner == s && leader.failure != nil {
			for n := range leader.attempted {
				a.names[n] = true
			}
			for _, p := range leader.state.members {
				if leader.attempted[p.Name()] {
					s.notePrimaryAttempt(ctx, p)
				}
			}
			err = leader.failure
		}
	case <-timer.C:
	}
	e.mu.Lock()
	state.waiters--
	published := !state.publishedAt.IsZero() && e.currentLocked(key) == state
	e.mu.Unlock()
	return nil, published, err
}

func (s *Smart) finishElection(flight *smartElection, published bool) {
	s.completeElection(flight, published, nil, nil)
}
func (s *Smart) completeElection(flight *smartElection, published bool, failure error, names map[string]bool) {
	state := flight.state
	m := flight.metadata
	if published {
		current, _ := s.store.GetUnwrapEntry(s.Name(), s.configName, s.unwrapKey(m))
		published = false
		if len(current.Proxies) > 0 && sameRecoveryMembers(s.GetProxies(false), state.members) {
			for _, p := range state.members {
				if p.Name() == current.Proxies[0] {
					published = matchesWinner(p, current.EndpointID) && !s.downloadCooling(m, routeID(p))
					break
				}
			}
		}
	}
	e := &s.elections
	e.mu.Lock()
	defer e.mu.Unlock()
	if state.leader != flight {
		return
	}
	state.leader = nil
	flight.failure, flight.attempted = failure, names
	if published {
		state.publishedAt = time.Now()
	}
	close(flight.done)
}
