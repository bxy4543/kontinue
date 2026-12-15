package apiserver

import (
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type CreateTemplateRequest struct {
	TemplateID   string `json:"templateId,omitempty"`
	Name         string `json:"name"`
	BaseImage    string `json:"baseImage"`
	WarmupScript string `json:"warmupScript,omitempty"`
	Tier         string `json:"tier,omitempty"`
	PinInL1Tmpfs bool   `json:"pinInL1Tmpfs"`
}

type TemplateTagRequest struct {
	Tag        string `json:"tag"`
	SnapshotID string `json:"snapshotId,omitempty"`
}

type CreateSandboxRequest struct {
	EgressPolicy                *protocol.EgressPolicy `json:"egressPolicy,omitempty"`
	RequestKey                  string                 `json:"-"`
	SandboxID                   string                 `json:"sandboxId,omitempty"`
	TemplateID                  string                 `json:"templateId,omitempty"`
	SnapshotID                  string                 `json:"snapshotId,omitempty"`
	BaseImage                   string                 `json:"baseImage,omitempty"`
	Tier                        string                 `json:"tier,omitempty"`
	EnvVars                     map[string]string      `json:"envVars,omitempty"`
	IdleTimeoutSeconds          int64                  `json:"idleTimeoutSeconds,omitempty"`
	CPUMillis                   int64                  `json:"cpuMillis,omitempty"`
	MemoryBytes                 int64                  `json:"memoryBytes,omitempty"`
	AllowFilesystemOnlyFallback bool                   `json:"allowFilesystemOnlyFallback,omitempty"`
	Metadata                    map[string]string      `json:"metadata,omitempty"`
	Volumes                     []protocol.VolumeMount `json:"volumes,omitempty"`
}

type UpdateSandboxTimeoutRequest struct {
	IdleTimeoutSeconds int64 `json:"idleTimeoutSeconds"`
}

type CreateSnapshotRequest struct {
	SnapshotID string `json:"snapshotId,omitempty"`
}

type CreateVolumeRequest struct {
	VolumeID string            `json:"volumeId,omitempty"`
	Name     string            `json:"name,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

type ForkSandboxRequest struct {
	RequestKey string                  `json:"-"`
	Count      int                     `json:"count"`
	EnvVars    map[string]string       `json:"envVars,omitempty"`
	Children   []store.ForkChildConfig `json:"children,omitempty"`
}
