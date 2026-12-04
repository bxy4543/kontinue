package apiserver

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (s *Server) handleSandboxes(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		params := r.URL.Query()
		limit := 100
		if parsed, err := strconv.Atoi(params.Get("limit")); err == nil {
			limit = parsed
		}
		page, nextCursor, err := s.cfg.Meta.ListSandboxPage(r.Context(), store.SandboxPageQuery{
			TenantID:   tenantID(r.Context()),
			State:      store.SandboxState(params.Get("state")),
			TemplateID: params.Get("templateId"),
			Cursor:     params.Get("cursor"),
			Limit:      limit,
		})
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		items := make([]sandboxResponse, len(page))
		for i := range page {
			items[i] = publicSandbox(&page[i])
		}
		writeJSON(w, http.StatusOK, map[string]any{"sandboxes": items, "nextCursor": nextCursor})
		return
	}
	if r.Method != http.MethodPost {
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	var req CreateSandboxRequest
	if !readRequest(w, r, &req, createSandboxLimit, false) {
		return
	}
	req.RequestKey = r.Header.Get(protocol.HeaderIdempotencyKey)
	sbx, err := s.CreateSandbox(r.Context(), req)
	if err != nil {
		writeLifecycleError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, issueSandbox(sbx))
}

func (s *Server) handleSandboxActions(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/v1/sandboxes/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		writeProblem(w, r, missingSandboxID, nil)
		return
	}
	sandboxID := parts[0]
	if len(parts) == 3 && parts[1] == "files" && parts[2] == "urls" && r.Method == http.MethodPost {
		var req SignedFileURLRequest
		if !readRequest(w, r, &req, requestLimit, false) {
			return
		}
		response, err := s.createSignedFileURL(r.Context(), sandboxID, req)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, response)
		return
	}
	if len(parts) > 2 {
		writeProblem(w, r, unknownSandboxAction, nil)
		return
	}
	if len(parts) == 2 && parts[1] == "files" && (r.Method == http.MethodGet || r.Method == http.MethodPut) {
		s.serveSignedFile(w, r, sandboxID)
		return
	}
	if len(parts) == 2 && parts[1] == "events" && r.Method == http.MethodGet {
		sbx, err := s.sandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": []map[string]any{{
			"type":        "sandbox." + strings.ToLower(string(sbx.State)),
			"sandboxId":   sbx.SandboxID,
			"state":       sbx.State,
			"executionId": sbx.ExecutionID,
			"lifecycleId": sbx.LifecycleID,
			"at":          sbx.UpdatedAt,
		}}})
		return
	}
	if len(parts) == 2 && parts[1] == "logs" && r.Method == http.MethodGet {
		sbx, err := s.sandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		pid, err := strconv.Atoi(r.URL.Query().Get("pid"))
		if err != nil || pid <= 0 || sbx.State != store.SandboxStateRunning {
			writeProblem(w, r, resourceNotFound, fmt.Errorf("running sandbox and positive pid are required"))
			return
		}
		route, err := s.routeForExecution(r.Context(), sbx)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		addr := route.PodIP
		if _, _, splitErr := net.SplitHostPort(addr); splitErr != nil {
			addr = net.JoinHostPort(addr, strconv.Itoa(protocol.DefaultKtdPort))
		}
		logs, err := s.ktdClient.ProcessLogs(r.Context(), addr, sbx.AccessToken, pid)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, logs)
		return
	}

	if len(parts) == 1 {
		switch r.Method {
		case http.MethodGet:
			sbx, err := s.sandbox(r.Context(), sandboxID)
			if errors.Is(err, store.ErrNotFound) {
				writeProblem(w, r, sandboxNotFound, err)
				return
			}
			if err != nil {
				writeLifecycleError(w, r, err)
				return
			}
			writeJSON(w, http.StatusOK, publicSandbox(sbx))
		case http.MethodDelete:
			deleted, err := s.deleteSandbox(r.Context(), sandboxID)
			if (!deleted && err == nil) || errors.Is(err, errOtherTenant) {
				// A retry after the sweeper commits deletion succeeds for its owner.
				// A same-name sandbox owned by someone else stays undisclosed.
				found, lookupErr := s.cfg.Meta.HasSandboxDeleteReceipt(r.Context(), sandboxID, tenantID(r.Context()))
				if lookupErr != nil {
					err = lookupErr
				} else if found {
					err = nil
				} else {
					err = store.ErrNotFound
				}
			}
			if err != nil {
				writeLifecycleError(w, r, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			writeProblem(w, r, methodNotAllowed, nil)
		}
		return
	}

	if r.Method != http.MethodPost {
		writeProblem(w, r, methodNotAllowed, nil)
		return
	}
	switch parts[1] {
	case "suspend":
		snap, err := s.SuspendSandbox(r.Context(), sandboxID)
		if err != nil {
			if errors.Is(err, store.ErrTransitionLocked) {
				writeProblem(w, r, transitionInProgress, err)
				return
			}
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, publicSnapshot(snap))
	case "resume":
		sbx, err := s.ResumeSandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, publicSandbox(sbx))
	case "fork":
		var fReq ForkSandboxRequest
		if !readRequest(w, r, &fReq, requestLimit, true) {
			return
		}
		fReq.RequestKey = r.Header.Get(protocol.HeaderIdempotencyKey)
		forks, err := s.ForkSandboxWithResults(r.Context(), sandboxID, fReq)
		if err != nil {
			switch {
			case errors.Is(err, store.ErrTransitionLocked):
				writeProblem(w, r, transitionInProgress, err)
			case errors.Is(err, store.ErrStaleExecutionFence):
				writeProblem(w, r, staleExecution, err)
			default:
				writeLifecycleError(w, r, err)
			}
			return
		}
		status, response := forkResponse(forks, issueSandbox)
		writeJSON(w, status, response)
	case "connect":
		sbx, err := s.ResumeSandbox(r.Context(), sandboxID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		if err := s.enqueueWebhookEvent(r.Context(), tenantID(r.Context()), "sandbox.connected", publicSandbox(sbx)); err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, issueSandbox(sbx))
	case "timeout":
		var timeoutReq UpdateSandboxTimeoutRequest
		if !readRequest(w, r, &timeoutReq, requestLimit, false) {
			return
		}
		sbx, err := s.UpdateSandboxTimeout(r.Context(), sandboxID, timeoutReq.IdleTimeoutSeconds)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, publicSandbox(sbx))
	case "snapshots":
		var snapshotReq CreateSnapshotRequest
		if !readRequest(w, r, &snapshotReq, requestLimit, true) {
			return
		}
		snapshot, err := s.CreatePersistentSnapshot(r.Context(), sandboxID, snapshotReq.SnapshotID)
		if err != nil {
			writeLifecycleError(w, r, err)
			return
		}
		writeJSON(w, http.StatusCreated, publicSnapshot(snapshot))
	default:
		writeProblem(w, r, unknownSandboxAction, nil)
	}
}
