package provider

import (
	"context"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

type priorityProbe struct {
	C.Proxy
	name  string
	check func(context.Context)
}

func (p *priorityProbe) Name() string { return p.name }
func (p *priorityProbe) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.check(ctx)
	return 1, nil
}

func TestProbePriorityAndReplacement(t *testing.T) {
	started := make(chan struct{})
	done := make(chan struct{})
	old := &priorityProbe{name: "old", check: func(ctx context.Context) { close(started); <-ctx.Done() }}
	hc := NewHealthCheck([]C.Proxy{old}, "https://example.org", 5000, 60, false, nil)
	defer hc.close()
	bp := baseProvider{healthCheck: hc}
	require.NoError(t, bp.PrioritizeHealthChecks("^HK"))
	go func() { hc.check(); close(done) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("old check not started")
	}
	seen := make(chan string, 3)
	var ps []C.Proxy
	for _, name := range []string{"other", "HK1", "HK2"} {
		n := name
		ps = append(ps, &priorityProbe{name: n, check: func(context.Context) { seen <- n }})
	}
	hc.setProxies(ps)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("old batch still running")
	}
	order := hc.probeOrder()
	require.Equal(t, "HK1", order[0].Name())
	require.Equal(t, "HK2", order[1].Name())
	require.Equal(t, "other", ps[0].Name())
	hc.check()
	require.Len(t, seen, 3)
}
func (p *priorityProbe) AliveForTestUrl(string) bool       { return true }
func (p *priorityProbe) LastDelayForTestUrl(string) uint16 { return 1 }
