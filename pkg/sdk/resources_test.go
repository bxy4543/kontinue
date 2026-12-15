package sdk

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func TestResourceSDKUsesSandboxGatewayCredentials(t *testing.T) {
	const sandboxID = "sbx-test"
	const accessToken = "sandbox-token"
	var wrote []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Kontinue-Sandbox-ID") != sandboxID {
			t.Fatalf("sandbox header = %q", r.Header.Get("X-Kontinue-Sandbox-ID"))
		}
		if r.Header.Get("X-Kontinue-Token") != accessToken {
			t.Fatalf("token header = %q", r.Header.Get("X-Kontinue-Token"))
		}
		switch r.URL.Path {
		case "/v1/process/exec":
			var request struct {
				Command []string `json:"command"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatal(err)
			}
			if len(request.Command) != 3 || (request.Command[2] != "printf hello" && request.Command[2] != "printf streamed") {
				t.Fatalf("command payload = %#v", request.Command)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"pid": 7, "stdout": "hello", "stderr": "", "exitCode": 0})
		case "/v1/process/logs/stream":
			_, _ = io.WriteString(w, `{"type":"stdout","data":"streamed"}`+"\n"+`{"type":"exit","exitCode":0}`+"\n")
		case "/v1/files/stream":
			var err error
			wrote, err = io.ReadAll(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			w.WriteHeader(http.StatusNoContent)
		case "/v1/files":
			_, _ = w.Write([]byte("hello"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := NewClient(ClientOptions{BaseURL: server.URL, GatewayURL: server.URL, HTTPClient: server.Client()})
	sandbox := client.attachSandbox(&Sandbox{SandboxID: sandboxID, AccessToken: accessToken})
	result, err := sandbox.Commands.Run(context.Background(), "printf hello", CommandRunOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if result.Stdout != "hello" {
		t.Fatalf("stdout = %q", result.Stdout)
	}
	var chunks []string
	streamed, err := sandbox.Commands.Run(context.Background(), "printf streamed", CommandRunOptions{OnStdout: func(chunk string) { chunks = append(chunks, chunk) }})
	if err != nil {
		t.Fatal(err)
	}
	if streamed.Stdout != "streamed" || len(chunks) != 1 || chunks[0] != "streamed" {
		t.Fatalf("streamed result = %#v callbacks = %#v", streamed, chunks)
	}
	if err := sandbox.Files.Write(context.Background(), "/tmp/hello", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if string(wrote) != "hello" {
		t.Fatalf("written bytes = %q", wrote)
	}
	content, err := sandbox.Files.Read(context.Background(), "/tmp/hello")
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "hello" {
		t.Fatalf("read bytes = %q", content)
	}
}

func TestSandboxCreateAndForkSendEgressPolicy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			EgressPolicy *protocol.EgressPolicy `json:"egressPolicy"`
			Children     []ForkChildOptions     `json:"children"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			return
		}
		switch r.URL.Path {
		case "/v1/sandboxes":
			if payload.EgressPolicy == nil {
				t.Error("missing create policy")
			}
			_, _ = io.WriteString(w, `{"sandboxId":"created","egressPolicy":{"allow":[]}}`)
		case "/v1/sandboxes/source/fork":
			if len(payload.Children) != 1 || payload.Children[0].EgressPolicy == nil {
				t.Error("missing fork policy")
			}
			_, _ = io.WriteString(w, `[]`)
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
		}
	}))
	defer server.Close()
	client := NewClient(ClientOptions{BaseURL: server.URL, GatewayURL: server.URL, TenantToken: "tenant"})
	policy := &protocol.EgressPolicy{Allow: []protocol.EgressRule{}}
	box, err := client.Sandboxes().Create(t.Context(), SandboxCreateOptions{TemplateID: "template", EgressPolicy: policy})
	if err != nil || box.EgressPolicy == nil {
		t.Fatalf("create lost the policy: %v", err)
	}
	if _, err := client.Fork(t.Context(), "source", ForkRequest{Children: []ForkChildOptions{{EgressPolicy: policy}}}); err != nil {
		t.Fatal(err)
	}
}

func TestClientConfiguration(t *testing.T) {
	t.Setenv("KONTINUE_API_URL", "https://api.example/")
	t.Setenv("KONTINUE_GATEWAY_URL", "https://gateway.example/")
	t.Setenv("KONTINUE_TENANT_TOKEN", "environment")
	client := NewClient(ClientOptions{TenantToken: "explicit"})
	if client.BaseURL != "https://api.example" || client.GatewayURL != "https://gateway.example" || client.TenantToken != "explicit" {
		t.Fatal("unexpected configuration precedence")
	}
	if client.Sandboxes().client != client || client.Volumes().client != client || client.Templates().client != client {
		t.Fatal("resource has a different client")
	}
}

func TestForkRetriesWithStableKeyAndExplicitEmptyVolumes(t *testing.T) {
	var keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keys = append(keys, r.Header.Get(protocol.HeaderIdempotencyKey))
		var body ForkRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Children) != 2 || body.Children[0].Volumes != nil || body.Children[1].Volumes == nil {
			t.Errorf("fork payload: %+v, %v", body, err)
		}
		if len(keys) == 1 {
			w.WriteHeader(503)
			return
		}
		_, _ = io.WriteString(w, "[]")
	}))
	defer server.Close()
	c := NewClient(ClientOptions{BaseURL: server.URL, GatewayURL: server.URL})
	if _, err := c.Fork(t.Context(), "parent", ForkRequest{Children: []ForkChildOptions{{}, {Volumes: []protocol.VolumeMount{}}}}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatal("expected the same non-empty key for both attempts")
	}
}

func TestCommandTimeoutInStreamAndLogs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == protocol.PathProcessExec {
			_, _ = io.WriteString(w, `{"pid":1,"exitCode":0}`)
			return
		}
		_, _ = io.WriteString(w, `{"type":"exit","pid":1,"exitCode":124,"timedOut":true}`)
	}))
	defer server.Close()
	commands := NewClient(ClientOptions{BaseURL: server.URL, GatewayURL: server.URL}).attachSandbox(&Sandbox{SandboxID: "box"}).Commands
	streamed, err := commands.Run(t.Context(), "sleep 1", CommandRunOptions{OnStdout: func(string) {}})
	if err == nil || streamed == nil || !streamed.TimedOut || streamed.ExitCode != 124 {
		t.Fatalf("stream: %+v %v", streamed, err)
	}
	logs, err := commands.Wait(t.Context(), 1)
	if err != nil || !logs.TimedOut || logs.ExitCode != 124 {
		t.Fatalf("logs: %+v %v", logs, err)
	}
}
