package adapter

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/stretchr/testify/require"
)

func TestPreviewURLTestPublishesOnlyAcceptedCurrentSample(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusNoContent)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("health test used %s", r.Method)
		}
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()

	p := NewProxy(outbound.NewDirect())
	expected, err := utils.NewUnsignedRanges[uint16]("204")
	require.NoError(t, err)
	publish := p.PreviewURLTest(t.Context(), server.URL, expected)
	require.NotNil(t, publish)
	require.Empty(t, p.DelayHistory())
	require.False(t, p.HasSuccessfulTestForURL(server.URL))
	require.True(t, publish())
	require.True(t, p.HasSuccessfulTestForURL(server.URL))
	require.False(t, p.HasSuccessfulTestForURL(server.URL+"/different"))

	publish = p.PreviewURLTest(t.Context(), server.URL, expected)
	require.NotNil(t, publish)
	status.Store(http.StatusServiceUnavailable)
	_, err = p.URLTest(t.Context(), server.URL, expected)
	require.NoError(t, err)
	require.False(t, p.AliveForTestUrl(server.URL))
	require.Nil(t, p.PreviewURLTest(t.Context(), server.URL, expected))
	require.False(t, publish())
	require.Len(t, p.DelayHistoryForTestUrl(server.URL), 2)
	require.False(t, p.AliveForTestUrl(server.URL))
}
