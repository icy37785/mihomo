package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

var errSmartRetryBudget = fmt.Errorf("reserved time for fresh Smart routes: %w", context.DeadlineExceeded)

// Only yield to the tunnel retry loop if this request still has a distinct,
// eligible path. A stalled last route retains the full caller deadline.
func (s *Smart) reserveFreshRetry(ctx context.Context, m *C.Metadata, members, pool, attempted []C.Proxy) bool {
	if s.selected.Load() != "" || ctx.Err() != nil || !sameRecoveryMembers(members, s.GetProxies(false)) {
		return false
	}
	tried := make(map[string]bool, len(attempted))
	for _, p := range attempted {
		tried[routeID(p)] = true
	}
	for _, p := range s.eligibleMembers(m, s.downloadCandidates(m, pool), false) {
		if !tried[routeID(p)] {
			return smartexternal.SetRetryExclusions(ctx, s.Name(), tried)
		}
	}
	return false
}

func (s *Smart) retryPool(ctx context.Context, m *C.Metadata, pool []C.Proxy) []C.Proxy {
	if m.SmartAttempt < 2 || s.selected.Load() != "" {
		return pool
	}
	tried := smartexternal.RetryExclusions(ctx, s.Name())
	if len(tried) == 0 {
		return pool
	}
	fresh := make([]C.Proxy, 0, len(pool))
	for _, p := range pool {
		if !tried[routeID(p)] {
			fresh = append(fresh, p)
		}
	}
	if len(s.eligibleMembers(m, s.downloadCandidates(m, fresh), false)) == 0 {
		return pool
	}
	return fresh
}

type dialTraceKey struct{}
type dialTrace struct {
	flow  string
	start time.Time
}

// The coordinator reports the winner separately. A successful candidate
// can still lose the race. Never log raw errors or destination addresses.
func (s *Smart) dialCandidate(ctx context.Context, p C.Proxy, m *C.Metadata, start time.Time) (C.Conn, error) {
	trace, _ := ctx.Value(dialTraceKey{}).(dialTrace)
	conn, err := p.DialContext(ctx, m)
	if trace.flow != "" && statistic.SmartTrafficObservationEnabled() {
		result, category := "connected", ""
		switch {
		case errors.Is(context.Cause(ctx), errSmartRetryBudget):
			result = "budget_exhausted"
		case ctx.Err() == context.Canceled:
			result = "race_canceled"
		case ctx.Err() == context.DeadlineExceeded || isSmartDeadline(err):
			result = "deadline"
		case errors.Is(err, context.Canceled):
			result = "canceled"
		case tunnel.ShouldStopRetry(err):
			result = "request_error"
		case err != nil:
			result = "failed"
			category = deliveryErrorClass(err)
		case conn == nil:
			result = "empty_connection"
		}
		logSmartDecision(struct {
			Event      string `json:"event"`
			Flow       string `json:"flow_id"`
			Request    string `json:"request_id"`
			Attempt    int    `json:"attempt"`
			Group      string `json:"group"`
			Node       string `json:"node"`
			Endpoint   string `json:"endpoint_id"`
			Result     string `json:"result"`
			ErrorClass string `json:"error_class,omitempty"`
			Offset     int64  `json:"start_ms"`
			Elapsed    int64  `json:"dial_ms"`
		}{"smart_candidate_dial", trace.flow, m.SmartRequestID, m.SmartAttempt, s.Name(), p.Name(), routeID(p), result, category, start.Sub(trace.start).Milliseconds(), time.Since(start).Milliseconds()})
	}
	return conn, err
}
