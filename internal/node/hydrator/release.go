package hydrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

func (s *Service) ReleaseSlot(ctx context.Context, req *protocol.ReleaseSlotRequest) (*protocol.ReleaseSlotResponse, error) {
	ctx, span := telemetry.StartSpan(ctx, "kontinued", "hydrator.release_slot",
		attribute.String(telemetry.AttrSandboxID, req.SandboxID),
		attribute.String(telemetry.AttrSlotID, req.SlotID),
	)
	defer telemetry.EndSpan(span, nil)

	if req.SlotID == "" || req.SandboxID == "" || req.ExecutionID <= 0 {
		return nil, fmt.Errorf("release requires slot, sandbox and execution IDs")
	}
	s.mu.Lock()
	st := s.activeSlots[req.SlotID]
	if st == nil || st.SandboxID != req.SandboxID || st.ExecutionID != req.ExecutionID || (req.LifecycleID != "" && req.LifecycleID != st.LifecycleID) {
		defer s.mu.Unlock()
		return s.releaseUnowned(req, st)
	}
	s.mu.Unlock()

	st.releaseMu.Lock()
	defer st.releaseMu.Unlock()
	s.mu.Lock()
	current := s.activeSlots[req.SlotID]
	if current != st {
		defer s.mu.Unlock()
		return s.releaseUnowned(req, current)
	}
	s.mu.Unlock()
	// A crash can leave both the receipt and the claim. Only an exact match
	// can retire the claim without running teardown again.
	if st.Phase == releasing && req.LifecycleID == st.LifecycleID {
		receipt, err := s.journal.previousRelease(req)
		if err != nil {
			return nil, err
		}
		if receipt.Released {
			if receipt.PodUID != st.Slot.PodUID {
				return nil, fmt.Errorf("release receipt Pod UID does not match slot %s", st.Slot.SlotID)
			}
			return s.finishRelease(st, receipt)
		}
	}
	if s.cfg.Routes != nil {
		if err := s.cfg.Routes.ReportExecution(ctx, st.route(s.cfg), store.ExecutionReport{State: store.OwnerChecking}); err != nil {
			return nil, err
		}
	}
	if st.restored {
		if st.FailureReason == errWrongOwner.Error() {
			return nil, errWrongOwner
		}
		inspector, ok := s.cfg.Driver.(runtimeInspector)
		if !ok {
			return nil, fmt.Errorf("cannot confirm runtime ownership")
		}
		if err := inspector.inspectInstance(ctx, st.ownership); err != nil && !errors.Is(err, errInstanceLost) {
			return nil, err
		}

	}
	st.Phase = releasing
	st.ReleaseTainted = !req.ReuseSlot
	if err := s.journal.write(st.ownership, false); err != nil {
		return nil, err
	}
	return s.finishReleaseAttempt(ctx, st, s.journal.receipt(req))
}

func (s *Service) finishInterruptedRelease(ctx context.Context, st *activeSlotState) error {
	req := &protocol.ReleaseSlotRequest{
		SlotID:      st.Slot.SlotID,
		SandboxID:   st.SandboxID,
		ExecutionID: st.ExecutionID,
		LifecycleID: st.LifecycleID,
	}
	receipt, err := s.journal.previousRelease(req)
	if err != nil {
		return err
	}
	if receipt.Released {
		if receipt.PodUID != st.Slot.PodUID {
			return fmt.Errorf("release receipt Pod UID does not match slot %s", st.Slot.SlotID)
		}
	} else {
		receipt, err = s.persistReleaseReceipt(ctx, st, s.journal.receipt(req))
		if err != nil {
			return err
		}
	}
	st.FailureReason = "node recovered an interrupted release"
	if err := s.report(ctx, st, store.OwnerFailed); err != nil {
		return err
	}
	_, err = s.finishRelease(st, receipt)
	return err
}

func (s *Service) finishReleaseAttempt(ctx context.Context, st *activeSlotState, receiptPath string) (*protocol.ReleaseSlotResponse, error) {
	response, err := s.persistReleaseReceipt(ctx, st, receiptPath)
	if err != nil {
		return nil, err
	}
	return s.finishRelease(st, response)
}

func (s *Service) releaseExecutionResources(ctx context.Context, st *activeSlotState) error {
	if err := s.cfg.Driver.StopSandboxContainer(ctx, st.Slot, st.ContainerID); err != nil {
		return err
	}
	if st.ViewID != "" && (st.restored || st.ViewPath == "") {
		if err := s.cfg.Arena.ConfirmReleaseView(st.ViewID, st.ViewPath, st.View); err != nil {
			return err
		}
	} else if st.ViewPath != "" {
		if err := s.cfg.Arena.ReleaseView(st.ViewPath); err != nil {
			return err
		}
	}
	if strings.HasPrefix(st.ContainerID, preparedIDPrefix) {
		if err := s.forgetPreparedGuest(st.ContainerID); err != nil {
			return err
		}
	}
	if st.FilesystemRootfsDir != "" {
		if err := os.RemoveAll(st.FilesystemRootfsDir); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) persistReleaseReceipt(ctx context.Context, st *activeSlotState, receiptPath string) (*protocol.ReleaseSlotResponse, error) {
	if err := s.releaseExecutionResources(ctx, st); err != nil {
		return nil, err
	}
	response := &protocol.ReleaseSlotResponse{Released: true, Tainted: st.ReleaseTainted, PodUID: st.Slot.PodUID}
	if err := s.journal.recordRelease(receiptPath, response); err != nil {
		return nil, err
	}
	return response, nil
}

// finishRelease runs under st.releaseMu after the release receipt is persisted.
func (s *Service) finishRelease(st *activeSlotState, receipt *protocol.ReleaseSlotResponse) (*protocol.ReleaseSlotResponse, error) {
	if err := s.journal.fenceReceipt(receipt); err != nil {
		return nil, err
	}
	if err := s.journal.remove(st.Slot.SlotID); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if st.LastCheckpoint != nil {
		delete(s.results, st.LastCheckpoint.Result.Manifest.SnapshotID)
	}
	if s.activeSlots[st.Slot.SlotID] == st {
		delete(s.activeSlots, st.Slot.SlotID)
	}
	if s.byContainer[st.ContainerID] == st {
		delete(s.byContainer, st.ContainerID)
		delete(s.pendingCkpt, st.ContainerID)
	}
	s.mu.Unlock()
	return receipt, nil
}
