package arena

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"

	"github.com/kontinue-sh/kontinue/internal/durablefs"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"golang.org/x/sync/singleflight"
)

const (
	TierL1Tmpfs        = "L1_TMPFS"
	TierL2NVMe         = "L2_NVME"
	TierL3ArenaFS      = "L3_ARENAFS"
	TierL3Materialized = "L3_MATERIALIZED"
)

type ManagerConfig struct {
	PageHints        PageHintStore
	PageServerSocket string
	LookupPeer       func(context.Context, string) (*protocol.NodeHeartbeat, error)
	NodeRPC          *noderpc.Identity
	NodeID           string
	P2PAddr          string
	L1TmpfsDir       string
	L2CASDir         string
	ViewsDir         string
	HooksSockPath    string
	RustArenaHelper  string
	RemoteStore      storage.Backend
	Recorder         *telemetry.FlightRecorder
}

// Manager orchestrates the 3-Tier Kontinue Memory Arena (L1 tmpfs, L2 NVMe 2MiB Blake3 CAS, and L3 ArenaFS FUSE + P2P).
type Manager struct {
	cfg          ManagerConfig
	pages        *pageClient
	pageServerID string

	captureGC   captureCollector
	releases    singleflight.Group
	pinMu       sync.RWMutex
	mu          sync.RWMutex
	l1Pinned    map[string]verifiedPin
	activeViews map[string]ViewCloser

	hookSrv  *http.Server
	uploadWG sync.WaitGroup
}

func NewManager(cfg ManagerConfig) (*Manager, error) {
	if cfg.L2CASDir != "" {
		if err := durablefs.MakeRoot(cfg.L2CASDir); err != nil {
			return nil, err
		}
	}
	for _, d := range []string{cfg.L1TmpfsDir, cfg.ViewsDir} {
		if d != "" {
			if err := os.MkdirAll(d, 0o700); err != nil {
				return nil, fmt.Errorf("mkdir %s: %w", d, err)
			}
		}
	}
	m := &Manager{
		cfg:          cfg,
		pageServerID: rand.Text(),
		l1Pinned:     make(map[string]verifiedPin),
		activeViews:  make(map[string]ViewCloser),
	}
	if cfg.PageServerSocket != "" {
		m.pages = newPageClient(cfg.PageServerSocket, m.savePageHints)
	}
	if cfg.HooksSockPath != "" {
		if err := m.startHooksUnixServer(cfg.HooksSockPath); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func (m *Manager) startHooksUnixServer(sockPath string) error {
	_ = os.MkdirAll(filepath.Dir(sockPath), 0o700)
	_ = os.Remove(sockPath)
	lis, err := net.Listen("unix", sockPath)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/arena/release-view", func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			ContainerID string `json:"containerId"`
			ViewPath    string `json:"viewPath"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// gVisor reports restore complete before it has read every page. Unmounting
		// here drops the pages file while the guest can still fault the rest, so
		// the view stays until ReleaseSlot.
		w.WriteHeader(http.StatusNoContent)
	})
	if m.cfg.Recorder != nil {
		mux.HandleFunc(protocol.PathDebugTraces, m.cfg.Recorder.Handler())
	}
	m.hookSrv = &http.Server{Handler: mux}
	go func() { _ = m.hookSrv.Serve(lis) }()
	return nil
}

func (m *Manager) PinnedSnapshotIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.l1Pinned))
	for id := range m.l1Pinned {
		ids = append(ids, id)
	}
	return ids
}

func (m *Manager) Shutdown() {
	if m.hookSrv != nil {
		_ = m.hookSrv.Close()
	}
	m.uploadWG.Wait()
}

func (m *Manager) Close() error {
	m.Shutdown()
	m.mu.RLock()
	paths := make([]string, 0, len(m.activeViews))
	for path := range m.activeViews {
		paths = append(paths, path)
	}
	m.mu.RUnlock()
	var err error
	for _, path := range paths {
		err = errors.Join(err, m.ReleaseView(path))
	}
	return err
}
