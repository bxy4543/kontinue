package apiserver

import (
	"fmt"
	"net/http"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	sandboxes, err := s.cfg.Meta.ListSandboxes(r.Context())
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	counts := make(map[store.SandboxState]int)
	for _, sandbox := range sandboxes {
		if visible(r.Context(), sandbox.TenantID) {
			counts[sandbox.State]++
		}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, state := range []store.SandboxState{store.SandboxStateCreating, store.SandboxStateRunning, store.SandboxStateSuspended, store.SandboxStateFailed} {
		fmt.Fprintf(w, "kontinue_sandboxes{state=%q} %d\n", state, counts[state])
	}
	volumes, err := s.cfg.Meta.ListVolumes(r.Context())
	if err == nil {
		count := 0
		for _, volume := range volumes {
			if visible(r.Context(), volume.TenantID) {
				count++
			}
		}
		fmt.Fprintf(w, "kontinue_volumes %d\n", count)
	}
}
