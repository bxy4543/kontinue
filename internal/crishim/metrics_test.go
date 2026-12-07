package crishim

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type sandboxRuntime struct {
	runtimeapi.RuntimeServiceClient
	err error
}

func (r *sandboxRuntime) RunPodSandbox(context.Context, *runtimeapi.RunPodSandboxRequest, ...grpc.CallOption) (*runtimeapi.RunPodSandboxResponse, error) {
	return nil, r.err
}
func TestCarrierSandboxTimings(t *testing.T) {
	upstream := &sandboxRuntime{}
	proxy := &Proxy{upstreamRuntime: upstream}
	req := &runtimeapi.RunPodSandboxRequest{Config: &runtimeapi.PodSandboxConfig{}}
	if _, err := proxy.RunPodSandbox(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	req.Config.Labels = map[string]string{protocol.LabelRole: protocol.RoleCarrierPod}
	if _, err := proxy.RunPodSandbox(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	upstream.err = errors.New("upstream")
	if _, err := proxy.RunPodSandbox(t.Context(), req); err != upstream.err {
		t.Fatal(err)
	}
	out := httptest.NewRecorder()
	proxy.CarrierMetrics(out, nil)
	for _, want := range []string{"sandbox_seconds_count 1\n", "sandbox_failure_seconds_count 1\n"} {
		if !strings.Contains(out.Body.String(), want) {
			t.Fatal(out.Body.String())
		}
	}
}
