package sdk

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

func (p *PTY) Run(ctx context.Context, command string, options CommandRunOptions) (*CommandResult, error) {
	request := protocol.ExecRequest{
		Command:    []string{"/bin/sh", "-c", command},
		WorkingDir: options.CWD,
		Env:        options.Env,
		Stdin:      options.Stdin,
		Background: options.Background,
	}
	if options.Timeout > 0 {
		request.TimeoutMs = options.Timeout.Milliseconds()
	}
	var response protocol.ExecResponse
	if err := p.client.sandboxJSON(ctx, p.sandbox, http.MethodPost, protocol.PathPTYSession, request, &response); err != nil {
		return nil, err
	}
	result := commandResult(response)
	return &result, nil
}

func (s *Sandbox) Kill(ctx context.Context) error {
	return s.client.doJSON(ctx, http.MethodDelete, "/v1/sandboxes/"+urlQueryEscape(s.SandboxID), nil, nil)
}

func (s *Sandbox) GetInfo(ctx context.Context) (*Sandbox, error) {
	accessToken := s.AccessToken
	var out Sandbox
	if err := s.client.doJSON(ctx, http.MethodGet, "/v1/sandboxes/"+urlQueryEscape(s.SandboxID), nil, &out); err != nil {
		return nil, err
	}
	if out.AccessToken == "" {
		out.AccessToken = accessToken
	}
	return s.client.attachSandbox(&out), nil
}

func (s *Sandbox) SetTimeout(ctx context.Context, timeout time.Duration) error {
	accessToken := s.AccessToken
	seconds := int64(timeout / time.Second)
	if timeout > 0 && seconds == 0 {
		seconds = 1
	}
	var out Sandbox
	if err := s.client.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+urlQueryEscape(s.SandboxID)+"/timeout", map[string]int64{"idleTimeoutSeconds": seconds}, &out); err != nil {
		return err
	}
	if out.AccessToken == "" {
		out.AccessToken = accessToken
	}
	*s = *s.client.attachSandbox(&out)
	return nil
}

func (s *Sandbox) Pause(ctx context.Context) error {
	return s.client.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+urlQueryEscape(s.SandboxID)+"/suspend", nil, nil)
}

func (s *Sandbox) Resume(ctx context.Context) error {
	accessToken := s.AccessToken
	var out Sandbox
	if err := s.client.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+urlQueryEscape(s.SandboxID)+"/resume", nil, &out); err != nil {
		return err
	}
	if out.AccessToken == "" {
		out.AccessToken = accessToken
	}
	*s = *s.client.attachSandbox(&out)
	return nil
}

func (s *Sandbox) GetHost(port int) string {
	base := s.client.GatewayURL
	parsed, err := url.Parse(base)
	if err != nil || parsed.Hostname() == "127.0.0.1" || parsed.Hostname() == "localhost" {
		return strings.TrimRight(base, "/") + "/" + fmt.Sprintf("%d-%s", port, url.PathEscape(s.SandboxID))
	}
	parsed.Host = fmt.Sprintf("%d-%s.%s", port, s.SandboxID, parsed.Hostname())
	return strings.TrimRight(parsed.String(), "/")
}

type SandboxResource struct {
	client *Client
}
