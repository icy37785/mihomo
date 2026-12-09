package route

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
	"github.com/metacubex/mihomo/component/smartexternal"
)

func TestExternalRewardsControllerAuthenticationAndReadback(t *testing.T) {
	smartexternal.Default.ResetConfiguration()
	defer smartexternal.Default.ResetConfiguration()
	handler := router(false, "test-secret", "", Cors{})
	request := func(method, path string, body any, auth bool) *httptest.ResponseRecorder {
		var data []byte
		if body != nil {
			data, _ = json.Marshal(body)
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(data))
		if auth {
			req.Header.Set("Authorization", "Bearer test-secret")
		}
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		return out
	}
	if got := request(http.MethodGet, smartexternal.Path, nil, false); got.Code != http.StatusUnauthorized {
		t.Fatalf("missing auth: %d", got.Code)
	}
	got := request(http.MethodGet, smartexternal.Path+"?summary=true", nil, true)
	var initial smartexternal.Status
	if got.Code != 200 || json.Unmarshal(got.Body.Bytes(), &initial) != nil || initial.RuntimeID == "" || initial.ConfigurationID == "" || initial.Applied || initial.SnapshotMode != "none" {
		t.Fatalf("identity: %d %s", got.Code, got.Body)
	}
	snapshot := smartexternal.Snapshot{SchemaVersion: 1, Model: smartexternal.Model, Mode: "observe", Identity: initial.Identity, Revision: 1, AsOf: time.Now(), Entries: []smartexternal.Entry{}}
	got = request(http.MethodPut, smartexternal.Path, snapshot, true)
	var ack smartexternal.Status
	if got.Code != 200 || json.Unmarshal(got.Body.Bytes(), &ack) != nil || ack.Revision != 1 || ack.Applied || ack.Mode != "observe" {
		t.Fatalf("ack: %d %s", got.Code, got.Body)
	}
	if got = request(http.MethodPut, smartexternal.Path, snapshot, true); got.Code != http.StatusConflict {
		t.Fatalf("stale snapshot: %d", got.Code)
	}
	snapshot.BaseRevision = 1
	snapshot.Revision = 2
	snapshot.Mode = "apply"
	if got = request(http.MethodPut, smartexternal.Path, snapshot, true); got.Code != http.StatusConflict {
		t.Fatalf("apply accepted: %d", got.Code)
	}
}
