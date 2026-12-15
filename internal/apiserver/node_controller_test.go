package apiserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/internal/store"
	api "github.com/kontinue-sh/kontinue/pkg/apis/kontinue/v1alpha1"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestSandboxPoolNodeReconciliation(t *testing.T) {
	ctx := t.Context()
	catalog := store.NewMemoryRuntimeCatalog()
	if err := catalog.UpsertNodeHeartbeat(ctx, protocol.NodeHeartbeat{NodeID: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	all := api.SandboxPool{Spec: api.SandboxPoolSpec{TargetIdlePerNode: 1}}
	selected := api.SandboxPool{Spec: api.SandboxPoolSpec{NodeSelector: map[string]string{"zone": "west"}, TargetIdlePerNode: 2}}
	paused := api.SandboxPool{Spec: api.SandboxPoolSpec{TargetIdlePerNode: 0}}
	for _, tc := range []struct {
		name     string
		code     int
		zone     string
		cordoned bool
		policies []api.SandboxPool
		want     int
	}{
		{"missing CRD", 404, "west", false, nil, 3},
		{"empty", 200, "west", false, []api.SandboxPool{}, 3},
		{"temporary failure", 503, "west", false, nil, 0},
		{"legacy RBAC without CRD", 403, "west", false, nil, 3},
		{"denied", 403, "west", false, nil, 0},
		{"paused", 200, "west", false, []api.SandboxPool{paused}, 0},
		{"overlap", 200, "west", false, []api.SandboxPool{all, selected, paused}, 2},
		{"reverse", 200, "west", false, []api.SandboxPool{selected, all}, 2},
		{"unmatched", 200, "east", false, []api.SandboxPool{selected}, 3},
		{"cordoned", 200, "west", true, []api.SandboxPool{selected}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var pods corev1.PodList
			lists := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				out := json.NewEncoder(w)
				switch r.Method + " " + r.URL.Path {
				case "GET /apis/kontinue.sh/v1alpha1/namespaces/pool/sandboxpools":
					lists++
					w.WriteHeader(tc.code)
					if tc.code == 200 {
						_ = out.Encode(api.SandboxPoolList{TypeMeta: metav1.TypeMeta{APIVersion: "kontinue.sh/v1alpha1", Kind: "SandboxPoolList"}, Items: tc.policies})
					}
				case "GET /apis/kontinue.sh/v1alpha1":
					if tc.name == "legacy RBAC without CRD" {
						w.WriteHeader(http.StatusNotFound)
					} else {
						_ = out.Encode(metav1.APIResourceList{GroupVersion: api.GroupVersion.String()})
					}
				case "GET /api/v1/nodes/worker":
					_ = out.Encode(corev1.Node{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"zone": tc.zone}}, Spec: corev1.NodeSpec{Unschedulable: tc.cordoned}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}})
				case "GET /api/v1/namespaces/pool/pods":
					_ = out.Encode(pods)
				case "POST /api/v1/namespaces/pool/pods":
					var pod corev1.Pod
					if err := json.NewDecoder(r.Body).Decode(&pod); err != nil {
						t.Error(err)
					}
					pods.Items = append(pods.Items, pod)
					_ = out.Encode(pod)
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			cfg := &rest.Config{Host: server.URL, QPS: 100, Burst: 100}
			kube := kubernetes.NewForConfigOrDie(cfg)
			pools := dynamic.NewForConfigOrDie(cfg).Resource(api.GroupVersion.WithResource("sandboxpools")).Namespace("pool")
			for range 2 {
				r := NewCarrierPoolReplenisher(kube, catalog, ReplenisherConfig{Namespace: "pool", Pools: pools, MinIdlePerNode: 2, IdleBurstBuffer: 1})
				r.reconcilePoolWatermarks(ctx)
			}
			mu.Lock()
			defer mu.Unlock()
			if lists != 2 || len(pods.Items) != tc.want {
				t.Fatalf("lists=%d creates=%d, want 2 and %d", lists, len(pods.Items), tc.want)
			}
		})
	}
}
