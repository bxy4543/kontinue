package apiserver

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"k8s.io/client-go/kubernetes"
)

func TestCarrierMetricsRequireOperator(t *testing.T) {
	t.Setenv("KONTINUE_TRACE_TOKENS_FILE", "")
	t.Setenv("KONTINUE_TRACE_TOKEN", "operator")
	cat := store.NewMemoryRuntimeCatalog()
	r := NewCarrierPoolReplenisher(&kubernetes.Clientset{}, cat, ReplenisherConfig{})
	s := NewServer(ServerConfig{Meta: store.NewMemoryMetadataStore(), Catalog: cat, Replenisher: r, TraceCredentials: telemetry.OperatorCredentialsFromEnv()})
	defer s.Close()
	s.recordAllocation(store.AllocationAlternative)
	for _, tc := range []struct {
		token  string
		status int
	}{{"tenant", 401}, {"operator", 200}} {
		req := httptest.NewRequest(http.MethodGet, protocol.PathCarrierMetrics, nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("status %d", w.Code)
		}
		if got := strings.Contains(w.Body.String(), `kontinue_carrier_allocations_total{allocation="COLD_REASSIGNED"} 1`); got != (tc.status == 200) {
			t.Fatal("unexpected metric visibility")
		}
	}
}
