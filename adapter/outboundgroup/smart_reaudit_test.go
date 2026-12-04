package outboundgroup

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/stretchr/testify/require"
)

func TestSmartMixedDialErrorsKeepHealthCheckEvidence(t *testing.T) {
	transport := errors.New("transport failure")
	deadline := context.DeadlineExceeded
	server := &outbound.HTTPConnectServerError{Status: "502 Bad Gateway"}
	require.True(t, onlySmartDeadlineErrors(errors.Join(deadline, deadline)))
	require.False(t, onlySmartDeadlineErrors(errors.Join(deadline, transport)))
	require.True(t, onlyHTTPConnectServerErrors(errors.Join(server, server)))
	require.False(t, onlyHTTPConnectServerErrors(errors.Join(server, deadline)))
}

type delayedRecoveryAuditProxy struct {
	smartRecoveryTestProxy
	probeStarted chan struct{}
	releaseProbe chan struct{}
}

func (p *delayedRecoveryAuditProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	close(p.probeStarted)
	select {
	case <-p.releaseProbe:
		p.alive.Store(true)
		return 1, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestSmartInFlightSingletonUsesRecoveredExit(t *testing.T) {
	dialStarted := make(chan struct{}, 2)
	stalled := smartTCPTestProxy{
		smartUDPTestProxy: smartUDPTestProxy{name: "stalled"},
		dial: func(ctx context.Context, _ *C.Metadata) (C.Conn, error) {
			dialStarted <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	backup := &delayedRecoveryAuditProxy{
		probeStarted: make(chan struct{}),
		releaseProbe: make(chan struct{}),
	}
	backup.smartUDPTestProxy = smartUDPTestProxy{name: "backup"}
	backup.dial = func(context.Context, *C.Metadata) (C.Conn, error) {
		conn, peer := net.Pipe()
		go func() {
			defer peer.Close()
			_, _ = peer.Write([]byte("ready"))
		}()
		return outbound.NewConn(conn, outbound.NewBase(outbound.BaseOption{Name: "backup", Type: C.Compatible})), nil
	}
	s := smartUDPTestGroup(t, stalled, backup)
	s.testUrl, s.expectedStatus = "http://health.example/", "204"
	groupCtx, stopGroup := context.WithCancel(t.Context())
	defer stopGroup()
	s.ctx = groupCtx
	seedCtx, seedCancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer seedCancel()
	_, err := s.DialContext(seedCtx, auditMetadata())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	<-dialStarted
	select {
	case <-backup.probeStarted:
	case <-time.After(time.Second):
		t.Fatal("background probe never started")
	}
	secondCtx, secondCancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer secondCancel()
	out := make(chan error, 1)
	go func() {
		conn, err := s.DialContext(secondCtx, auditMetadata())
		if conn != nil {
			defer conn.Close()
			_ = conn.SetReadDeadline(time.Now().Add(time.Second))
			content := make([]byte, 5)
			_, err = io.ReadFull(conn, content)
			if err == nil && string(content) != "ready" {
				err = io.ErrUnexpectedEOF
			}
		}
		out <- err
	}()
	select {
	case <-dialStarted:
	case <-secondCtx.Done():
		t.Fatal("second request never dialed the original exit")
	}
	close(backup.releaseProbe)
	require.Eventually(t, func() bool { return s.recoveredExit.Load() != nil }, 200*time.Millisecond, time.Millisecond)
	require.NoError(t, <-out, "next request should use the recovered exit while still within its deadline")
}

func TestSmartFloodExplorationPreservesPriorityAndTierCoverage(t *testing.T) {
	p := func(name string) C.Proxy { return smartUDPTestProxy{name: name} }
	a := &smartFloodAttempts{nodes: map[string]struct{}{"high-old": {}, "low-old": {}}}
	rank := func(name string) float64 {
		switch name {
		case "high-old", "high-new", "high-extra":
			return 2
		default:
			return 1
		}
	}
	got := a.prioritize([]C.Proxy{p("high-old"), p("high-new"), p("high-extra"), p("low-old"), p("low-new")}, rank, 4)
	var names []string
	for _, node := range got {
		names = append(names, node.Name())
	}
	require.Equal(t, []string{"high-new", "high-extra", "high-old", "low-new"}, names)
}
