package apiserver

import (
	"errors"
	"net/http"
	"strings"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (s *Server) handleVolumes(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		volumes, err := s.cfg.Meta.ListVolumes(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		out := make([]store.VolumeRecord, 0, len(volumes))
		for i := range volumes {
			if visible(r.Context(), volumes[i].TenantID) {
				out = append(out, volumes[i])
			}
		}
		writeJSON(w, http.StatusOK, out)
	case http.MethodPost:
		var req CreateVolumeRequest
		if !readRequest(w, r, &req, requestLimit, false) {
			return
		}
		if req.VolumeID == "" {
			req.VolumeID = "vol-" + randHex(8)
		}
		if !protocol.ValidVolumeID(req.VolumeID) {
			writeProblem(w, r, invalidVolume, nil)
			return
		}
		volume := &store.VolumeRecord{
			TenantID: tenantID(r.Context()),
			VolumeID: req.VolumeID,
			Name:     req.Name,
			Metadata: req.Metadata,
		}
		if err := s.cfg.Meta.CreateVolume(r.Context(), volume); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		writeJSON(w, http.StatusCreated, volume)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleVolumeByID(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/volumes/")
	volume, err := s.volume(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, resourceNotFound, err)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, volume)
	case http.MethodDelete:
		if err := s.cfg.Meta.DeleteVolume(r.Context(), volume); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}
