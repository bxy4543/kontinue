package apiserver

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/kontinue-sh/kontinue/internal/store"
)

func (s *Server) handleTemplates(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		list, err := s.cfg.Meta.ListTemplates(r.Context())
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		public := make([]templateResponse, 0, len(list))
		for i := range list {
			if visible(r.Context(), list[i].TenantID) {
				public = append(public, publicTemplate(&list[i]))
			}
		}
		writeJSON(w, http.StatusOK, public)
	case http.MethodPost:
		var req CreateTemplateRequest
		if !readRequest(w, r, &req, requestLimit, false) {
			return
		}
		tpl, err := s.BuildGoldenTemplate(r.Context(), req)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, publicTemplate(tpl))
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}

func (s *Server) handleTemplateByID(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.Trim(strings.TrimPrefix(r.URL.Path, "/v1/templates/"), "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) == 2 && parts[1] == "builds" {
		tpl, err := s.template(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if r.Method == http.MethodPost {
			var req CreateTemplateRequest
			if !readRequest(w, r, &req, requestLimit, true) {
				return
			}
			rebuilt, err := s.RebuildGoldenTemplate(r.Context(), tpl.TemplateID, req)
			if err != nil {
				writeLifecycleError(w, r, err)
				return
			}
			writeJSON(w, http.StatusCreated, publicTemplate(rebuilt))
			return
		}
		if r.Method == http.MethodGet {
			out := make([]templateBuildResponse, 0, len(tpl.History))
			for _, build := range tpl.History {
				out = append(out, publicTemplateBuild(build))
			}
			writeJSON(w, http.StatusOK, out)
			return
		}
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	if len(parts) == 2 && parts[1] == "logs" {
		if r.Method != http.MethodGet {
			writeProblem(w, r, methodNotAllowed, nil)
			return
		}
		tpl, err := s.template(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"templateId": tpl.TemplateID, "version": tpl.Version, "phase": tpl.Phase, "statusMessage": tpl.StatusMessage, "logs": append([]string(nil), tpl.BuildLogs...)})
		return
	}
	if len(parts) == 2 && parts[1] == "tags" {
		if r.Method != http.MethodPost {
			writeProblem(w, r, methodNotAllowed, nil)
			return
		}
		var req TemplateTagRequest
		if !readRequest(w, r, &req, requestLimit, false) {
			return
		}
		unlock, err := s.lockTemplateMutation(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		defer unlock()
		tpl, err := s.template(r.Context(), parts[0])
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if strings.TrimSpace(req.Tag) == "" {
			writeProblem(w, r, invalidJSON, fmt.Errorf("tag is required"))
			return
		}
		snapshotID := req.SnapshotID
		if snapshotID == "" {
			snapshotID = tpl.GoldenSnapshotID
		}
		if snapshotID == "" {
			writeProblem(w, r, transitionInProgress, fmt.Errorf("template has no ready snapshot"))
			return
		}
		snapshot, err := s.cfg.Meta.GetSnapshot(r.Context(), snapshotID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if snapshot.TemplateID != tpl.TemplateID || !snapshotVisible(r.Context(), snapshot) {
			writeProblem(w, r, resourceNotFound, store.ErrNotFound)
			return
		}
		if tpl.Tags[req.Tag] == snapshotID {
			writeJSON(w, http.StatusOK, publicTemplate(tpl))
			return
		}
		if tpl.Tags == nil {
			tpl.Tags = make(map[string]string)
		}
		tpl.Tags[req.Tag] = snapshotID
		if err := s.cfg.Meta.UpdateTemplate(r.Context(), tpl, recordEvent("template.tag.updated", tpl, publicTemplate)); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		writeJSON(w, http.StatusOK, publicTemplate(tpl))
		return
	}
	if len(parts) != 1 || parts[0] == "" {
		writeProblem(w, r, resourceNotFound, nil)
		return
	}
	id := parts[0]
	if r.Method == http.MethodDelete {
		unlock, err := s.lockTemplateMutation(r.Context(), id)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		defer unlock()
	}
	tpl, err := s.template(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeProblem(w, r, templateNotFound, err)
		return
	}
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, publicTemplate(tpl))
	case http.MethodDelete:
		if templateBuildActive(tpl) {
			writeProblem(w, r, transitionInProgress, fmt.Errorf("template build is still active"))
			return
		}
		if err := s.cfg.Meta.DeleteTemplate(r.Context(), id); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		s.wakeWebhookWorker()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeProblem(w, r, methodNotAllowed, nil)
	}
}
