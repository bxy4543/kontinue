package apiserver

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadRequest(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		optional   bool
		status     int
	}{
		{"object", `{"name":"x"}`, false, 200},
		{"required", "", false, 400},
		{"optional empty stream", "", true, 200},
		{"null", "null", true, 400},
		{"unknown", `{"old":1}`, false, 400},
		{"two objects", "{} {}", false, 400},
		{"trailing garbage", "{} x", false, 400},
		{"at limit", "{}" + strings.Repeat(" ", 14), false, 200},
		{"truncated second object", "{}" + strings.Repeat(" ", 14) + "{}", true, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
			r.ContentLength = -1
			w := httptest.NewRecorder()
			var req CreateVolumeRequest
			ok := readRequest(w, r, &req, 16, tc.optional)
			if ok != (tc.status == 200) || w.Code != tc.status {
				t.Fatalf("ok=%v status=%d body=%s", ok, w.Code, w.Body.String())
			}
		})
	}
}
