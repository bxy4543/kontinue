package hydrator

import (
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func TestFirstCarrierPublicationOnly(t *testing.T) {
	w := NewCarrierPodWatcher(nil, nil, WatcherConfig{})
	w.started = time.Now().Add(-time.Second)
	for _, s := range []string{"invalid", "0", strconv.FormatInt(time.Now().UnixMilli(), 10)} {
		sb := &runtimeapi.PodSandbox{Id: s, Labels: map[string]string{protocol.LabelCarrierSubmitted: s}}
		w.observePublication(sb)
		w.observePublication(sb)
	}
	out := httptest.NewRecorder()
	w.CarrierMetrics(out, nil)
	if !strings.Contains(out.Body.String(), "publication_seconds_count 1\n") {
		t.Fatal(out.Body.String())
	}
}
