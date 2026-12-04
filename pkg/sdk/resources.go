package sdk

import (
	"context"
	"net/http"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type SandboxCreateOptions struct {
	SandboxID                   string                 `json:"sandboxId,omitempty"`
	EgressPolicy                *protocol.EgressPolicy `json:"egressPolicy,omitempty"`
	TemplateID                  string                 `json:"templateId,omitempty"`
	SnapshotID                  string                 `json:"snapshotId,omitempty"`
	BaseImage                   string                 `json:"baseImage,omitempty"`
	Tier                        string                 `json:"tier,omitempty"`
	IdleTimeoutSeconds          int64                  `json:"idleTimeoutSeconds,omitempty"`
	EnvVars                     map[string]string      `json:"envVars,omitempty"`
	Metadata                    map[string]string      `json:"metadata,omitempty"`
	CPUMillis                   int64                  `json:"cpuMillis,omitempty"`
	MemoryBytes                 int64                  `json:"memoryBytes,omitempty"`
	AllowFilesystemOnlyFallback bool                   `json:"allowFilesystemOnlyFallback,omitempty"`
	Volumes                     []protocol.VolumeMount `json:"volumes,omitempty"`
}

func (r *SandboxResource) Create(ctx context.Context, options SandboxCreateOptions) (*Sandbox, error) {
	return r.client.CreateSandbox(ctx, options)
}

func (r *SandboxResource) Connect(ctx context.Context, sandboxID string) (*Sandbox, error) {
	return r.client.Connect(ctx, sandboxID)
}

func (r *SandboxResource) List(ctx context.Context, state, templateID, cursor string, limit int) ([]*Sandbox, string, error) {
	page, err := r.client.ListSandboxes(ctx, state, templateID, cursor, limit)
	if err != nil {
		return nil, "", err
	}
	result := make([]*Sandbox, 0, len(page.Sandboxes))
	for i := range page.Sandboxes {
		result = append(result, r.client.attachSandbox(&page.Sandboxes[i]))
	}
	return result, page.NextCursor, nil
}

func (c *Client) Sandboxes() *SandboxResource {
	return &SandboxResource{client: c}
}

type VolumeResource struct{ client *Client }

func (r *VolumeResource) Create(ctx context.Context, request VolumeCreateOptions) (*Volume, error) {
	return r.client.CreateVolume(ctx, request)
}

func (r *VolumeResource) List(ctx context.Context) ([]Volume, error) {
	return r.client.ListVolumes(ctx)
}

type TemplateResource struct{ client *Client }

func (r *TemplateResource) Create(ctx context.Context, options TemplateCreateOptions) (*Template, error) {
	return r.client.CreateTemplate(ctx, options)
}

func (r *TemplateResource) List(ctx context.Context) ([]Template, error) {
	return r.client.ListTemplates(ctx)
}

func (r *TemplateResource) Get(ctx context.Context, templateID string) (*Template, error) {
	return r.client.GetTemplate(ctx, templateID)
}

func (r *TemplateResource) Exists(ctx context.Context, templateID string) (bool, error) {
	_, err := r.Get(ctx, templateID)
	if err == nil {
		return true, nil
	}
	if apiErr, ok := err.(*APIError); ok && apiErr.Status == http.StatusNotFound {
		return false, nil
	}
	return false, err
}

func (c *Client) Volumes() *VolumeResource     { return &VolumeResource{client: c} }
func (c *Client) Templates() *TemplateResource { return &TemplateResource{client: c} }
