package apiserver

import (
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/sdk"
)

func TestSDKCapacityRetryReusesCreateIntent(t *testing.T) {
	meta := store.NewMemoryMetadataStore()
	s := NewServer(ServerConfig{TenantKeys: TenantKeys{sha256.Sum256([]byte("test-key")): "caller"}, Meta: meta, Catalog: store.NewMemoryRuntimeCatalog()})
	defer s.Close()
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()
	client := sdk.NewClient(sdk.ClientOptions{BaseURL: ts.URL, TenantToken: "test-key", MaxRetries: 1})
	for call := 1; call <= 2; call++ {
		_, err := client.CreateSandbox(t.Context(), sdk.SandboxCreateOptions{BaseImage: "test"})
		var apiErr *sdk.APIError
		if !errors.As(err, &apiErr) || apiErr.Status != http.StatusServiceUnavailable {
			t.Fatalf("create: %v", err)
		}
		boxes, err := meta.ListSandboxesToSweep(t.Context())
		if err != nil || len(boxes) != call {
			t.Fatalf("%d calls left %d intents: %v", call, len(boxes), err)
		}
	}
}
