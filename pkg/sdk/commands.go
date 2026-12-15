package sdk

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type CommandRunOptions struct {
	Background bool
	CWD        string
	Env        map[string]string
	Stdin      string
	Timeout    time.Duration
	OnStdout   func(string)
	OnStderr   func(string)
}

type CommandResult struct {
	PID      int
	Stdout   string
	Stderr   string
	ExitCode int
	Error    string
	TimedOut bool
	Duration time.Duration
	Running  bool
}

type CommandExitError struct {
	Result *CommandResult
}

func (e *CommandExitError) Error() string {
	return fmt.Sprintf("command exited with code %d", e.Result.ExitCode)
}

type CommandHandle struct {
	commands *Commands
	PID      int
}

func (h *CommandHandle) Wait(ctx context.Context) (*CommandResult, error) {
	result, err := h.commands.Wait(ctx, h.PID)
	if err != nil {
		return nil, err
	}
	if result.ExitCode != 0 {
		return result, &CommandExitError{Result: result}
	}
	return result, nil
}

func (h *CommandHandle) Kill(ctx context.Context) error {
	return h.commands.Kill(ctx, h.PID)
}

type Commands struct {
	client  *Client
	sandbox *Sandbox
}

func (c *Commands) Run(ctx context.Context, command string, options CommandRunOptions) (*CommandResult, error) {
	streamOutput := !options.Background && (options.OnStdout != nil || options.OnStderr != nil)
	timeoutMs := int64(0)
	if options.Timeout > 0 {
		timeoutMs = options.Timeout.Milliseconds()
		if timeoutMs == 0 {
			timeoutMs = 1
		}
	}
	request := protocol.ExecRequest{
		Command:    []string{"/bin/sh", "-c", command},
		WorkingDir: options.CWD,
		Env:        options.Env,
		Stdin:      options.Stdin,
		TimeoutMs:  timeoutMs,
		Background: options.Background || streamOutput,
	}
	var response protocol.ExecResponse
	if err := c.client.sandboxJSON(ctx, c.sandbox, http.MethodPost, protocol.PathProcessExec, request, &response); err != nil {
		return nil, err
	}
	result := commandResult(response)
	if streamOutput {
		streamed, err := c.stream(ctx, result, options)
		if err != nil {
			return nil, err
		}
		if streamed.ExitCode != 0 {
			return streamed, &CommandExitError{Result: streamed}
		}
		return streamed, nil
	}
	if !options.Background && result.ExitCode != 0 {
		return &result, &CommandExitError{Result: &result}
	}
	return &result, nil
}

func (c *Commands) stream(ctx context.Context, initial CommandResult, options CommandRunOptions) (*CommandResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.client.GatewayURL+protocol.PathProcessLogStream+"?pid="+url.QueryEscape(fmt.Sprint(initial.PID)), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Kontinue-Sandbox-ID", c.sandbox.SandboxID)
	req.Header.Set("X-Kontinue-Token", c.sandbox.AccessToken)
	resp, err := c.client.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("sandbox process stream status %d", resp.StatusCode)
	}
	result := initial
	result.Stdout = ""
	result.Stderr = ""
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	for scanner.Scan() {
		var event struct {
			Type     string `json:"type"`
			Data     string `json:"data"`
			ExitCode int    `json:"exitCode"`
			TimedOut bool   `json:"timedOut"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return nil, err
		}
		switch event.Type {
		case "stdout":
			result.Stdout += event.Data
			if options.OnStdout != nil {
				options.OnStdout(event.Data)
			}
		case "stderr":
			result.Stderr += event.Data
			if options.OnStderr != nil {
				options.OnStderr(event.Data)
			}
		case "exit":
			result.ExitCode = event.ExitCode
			result.TimedOut = event.TimedOut
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return &result, nil
}

func (c *Commands) Connect(pid int) *CommandHandle {
	return &CommandHandle{commands: c, PID: pid}
}

func (c *Commands) List(ctx context.Context) ([]protocol.ProcessInfo, error) {
	var out []protocol.ProcessInfo
	return out, c.client.sandboxJSON(ctx, c.sandbox, http.MethodGet, protocol.PathProcessList, nil, &out)
}

func (c *Commands) Kill(ctx context.Context, pid int) error {
	return c.client.sandboxJSON(ctx, c.sandbox, http.MethodPost, protocol.PathProcessKill+"?pid="+url.QueryEscape(fmt.Sprint(pid)), nil, nil)
}

func (c *Commands) Wait(ctx context.Context, pid int) (*CommandResult, error) {
	for {
		var response protocol.ProcessLogsResponse
		if err := c.client.sandboxJSON(ctx, c.sandbox, http.MethodGet, protocol.PathProcessLogs+"?pid="+url.QueryEscape(fmt.Sprint(pid)), nil, &response); err != nil {
			return nil, err
		}
		result := CommandResult{
			PID:      response.PID,
			Stdout:   response.Stdout,
			Stderr:   response.Stderr,
			ExitCode: response.ExitCode,
			Running:  response.Running,
			TimedOut: response.TimedOut,
		}
		if !response.Running {
			return &result, nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

func commandResult(response protocol.ExecResponse) CommandResult {
	return CommandResult{
		PID:      response.PID,
		Stdout:   response.Stdout,
		Stderr:   response.Stderr,
		ExitCode: response.ExitCode,
		TimedOut: response.TimedOut,
		Duration: time.Duration(response.DurationMs) * time.Millisecond,
	}
}
