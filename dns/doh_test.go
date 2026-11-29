package dns

import (
	"context"
	"sync"
	"testing"

	"github.com/metacubex/http"
	"github.com/stretchr/testify/require"
)

func TestDoHConcurrentFailuresReuseReplacementClient(t *testing.T) {
	doh := newDoHClient("http://127.0.0.1/dns-query", nil, false, nil, nil, "").(*dnsOverHTTPS)
	t.Cleanup(func() { require.NoError(t, doh.Close()) })
	ctx := t.Context()
	failed, _, err := doh.getClient(ctx)
	require.NoError(t, err)

	const count = 8
	var wg sync.WaitGroup
	clients := make(chan *http.Client, count)
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Go(func() {
			client, err := doh.resetClient(ctx, failed, context.DeadlineExceeded)
			clients <- client
			errs <- err
		})
	}
	wg.Wait()
	replacement := <-clients
	require.NotSame(t, failed, replacement)
	for i := 1; i < count; i++ {
		require.Same(t, replacement, <-clients)
	}
	for i := 0; i < count; i++ {
		require.NoError(t, <-errs)
	}
}
