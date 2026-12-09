package route

import (
	"encoding/json"
	"io"
	"time"

	"github.com/metacubex/chi"
	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
	"github.com/metacubex/mihomo/component/smartexternal"
)

func smartExternalRouter() http.Handler {
	r := chi.NewRouter()
	r.Get("/external-rewards/policy", func(w http.ResponseWriter, r *http.Request) {
		render.JSON(w, r, smartexternal.Default.Policy())
	})
	r.Post("/external-rewards/policy/reload", func(w http.ResponseWriter, r *http.Request) {
		policy, err := smartexternal.Default.ReloadPolicy()
		if err != nil {
			render.Status(r, http.StatusInternalServerError)
			render.JSON(w, r, render.M{"error": err.Error()})
			return
		}
		render.JSON(w, r, policy)
	})
	r.Get("/external-rewards", func(w http.ResponseWriter, r *http.Request) {
		status := smartexternal.Default.Status(time.Now())
		if r.URL.Query().Get("summary") == "true" {
			status.Entries = nil
		}
		render.JSON(w, r, status)
	})
	r.Put("/external-rewards", func(w http.ResponseWriter, r *http.Request) {
		var snapshot smartexternal.Snapshot
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&snapshot); err != nil {
			render.Status(r, http.StatusBadRequest)
			render.JSON(w, r, render.M{"error": "invalid external reward snapshot"})
			return
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			render.Status(r, http.StatusBadRequest)
			render.JSON(w, r, render.M{"error": "external reward request must contain one snapshot"})
			return
		}
		if err := smartexternal.Default.Replace(snapshot, time.Now()); err != nil {
			render.Status(r, http.StatusConflict)
			render.JSON(w, r, render.M{"error": err.Error()})
			return
		}
		status := smartexternal.Default.Status(time.Now())
		status.Entries = nil
		render.JSON(w, r, status)
	})
	return r
}
