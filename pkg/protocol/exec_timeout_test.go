package protocol

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type deadlineTransport struct {
	t            *testing.T
	lower, upper time.Duration
}

func (d deadlineTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, ok := req.Context().Deadline()
	if remaining := time.Until(deadline); !ok || remaining < d.lower || remaining > d.upper {
		d.t.Errorf("HTTP budget %v, want %v..%v", remaining, d.lower, d.upper)
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
}

func TestExecHonorsCommandBudgetAndCallerDeadline(t *testing.T) {
	client := NewKtdClient(30 * time.Second)
	req := ExecRequest{TimeoutMs: 120000}
	client.httpClient.Transport = deadlineTransport{t: t, lower: 120 * time.Second, upper: 135 * time.Second}
	if _, err := client.Exec(t.Context(), "guest", "", req); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client.httpClient.Transport = deadlineTransport{t: t, upper: 5 * time.Second}
	if _, err := client.Exec(ctx, "guest", "", req); err != nil {
		t.Fatal(err)
	}
	if client.httpClient.Timeout != 30*time.Second {
		t.Fatal("shared timeout changed")
	}
}
