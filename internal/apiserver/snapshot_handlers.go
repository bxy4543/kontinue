package apiserver

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func (s *Server) handleSnapshots(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		all, err := s.cfg.Meta.ListAllSnapshots(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		out := make([]snapshotResponse, 0, len(all))
		for i := range all {
			if snapshotVisible(r.Context(), &all[i]) {
				out = append(out, publicSnapshot(&all[i]))
			}
		}
		writeJSON(w, http.StatusOK, out)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleSnapshotByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/snapshots/")
	snapshot, err := s.cfg.Meta.GetSnapshot(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, resourceNotFound, err)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	if !snapshotVisible(r.Context(), snapshot) {
		writeProblem(w, r, resourceNotFound, store.ErrNotFound)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, publicSnapshot(snapshot))
	case http.MethodDelete:
		if err := s.cfg.Meta.MarkSnapshotSuperseded(r.Context(), id); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func snapshotVisible(ctx context.Context, snapshot *store.SnapshotRecord) bool {
	return snapshot.TenantID != "" && visible(ctx, snapshot.TenantID)
}
