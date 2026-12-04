package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sync"

	"golang.org/x/net/websocket"
)

type PTY struct {
	client   *Client
	sandbox  *Sandbox
	mu       sync.Mutex
	sessions map[int]*PtySession
}

type PtyCreateOptions struct {
	Cmd    string
	Args   []string
	Env    map[string]string
	CWD    string
	Cols   int
	Rows   int
	OnData func([]byte)
	OnExit func(int)
}

type PtySession struct {
	conn      *websocket.Conn
	PID       int
	done      chan struct{}
	ready     chan error
	closeOnce sync.Once
	writeMu   sync.Mutex
	options   PtyCreateOptions
}

func (p *PTY) Create(ctx context.Context, options PtyCreateOptions) (*PtySession, error) {
	return p.open(ctx, options, 0)
}

func (p *PTY) open(ctx context.Context, options PtyCreateOptions, pid int) (*PtySession, error) {
	if options.Cmd == "" {
		options.Cmd = "/bin/sh"
	}
	if options.Cols == 0 {
		options.Cols = 80
	}
	if options.Rows == 0 {
		options.Rows = 24
	}
	params := url.Values{}
	if pid > 0 {
		params.Set("pid", fmt.Sprint(pid))
	} else {
		params.Set("cmd", options.Cmd)
		args, err := json.Marshal(options.Args)
		if err != nil {
			return nil, err
		}
		params.Set("args", string(args))
		params.Set("cols", fmt.Sprint(options.Cols))
		params.Set("rows", fmt.Sprint(options.Rows))
		if options.CWD != "" {
			params.Set("cwd", options.CWD)
		}
		if len(options.Env) > 0 {
			envs, err := json.Marshal(options.Env)
			if err != nil {
				return nil, err
			}
			params.Set("envs", string(envs))
		}
	}
	base := p.client.GatewayURL
	parsed, err := url.Parse(base)
	if err != nil {
		return nil, err
	}
	origScheme := parsed.Scheme
	parsed.Scheme = map[string]string{"http": "ws", "https": "wss", "ws": "ws", "wss": "wss"}[origScheme]
	if parsed.Scheme == "" {
		return nil, fmt.Errorf("unsupported Gateway URL scheme %q", origScheme)
	}
	parsed.Path = "/v1/pty"
	parsed.RawQuery = params.Encode()
	config, err := websocket.NewConfig(parsed.String(), base)
	if err != nil {
		return nil, err
	}
	config.Header.Set("X-Kontinue-Sandbox-ID", p.sandbox.SandboxID)
	config.Header.Set("X-Kontinue-Token", p.sandbox.AccessToken)
	config.Protocol = []string{"kontinue"}
	conn, err := websocket.DialConfig(config)
	if err != nil {
		return nil, err
	}
	session := &PtySession{
		conn:    conn,
		done:    make(chan struct{}),
		ready:   make(chan error, 1),
		options: options,
	}
	go session.readLoop()
	select {
	case err := <-session.ready:
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
	case <-ctx.Done():
		_ = conn.Close()
		return nil, ctx.Err()
	}
	p.mu.Lock()
	if p.sessions == nil {
		p.sessions = make(map[int]*PtySession)
	}
	p.sessions[session.PID] = session
	p.mu.Unlock()
	return session, nil
}

func (p *PtySession) readLoop() {
	ready := false
	defer func() {
		if !ready {
			p.ready <- fmt.Errorf("PTY WebSocket closed before ready")
		}
		p.closeOnce.Do(func() { close(p.done) })
	}()
	for {
		var payload []byte
		if err := websocket.Message.Receive(p.conn, &payload); err != nil {
			return
		}
		var control struct {
			Type     string `json:"type"`
			PID      int    `json:"pid"`
			ExitCode int    `json:"exitCode"`
		}
		if json.Unmarshal(payload, &control) == nil && control.Type == "ready" && control.PID > 0 {
			p.PID = control.PID
			ready = true
			p.ready <- nil
			continue
		}
		if json.Unmarshal(payload, &control) == nil && control.Type == "exit" {
			if p.options.OnExit != nil {
				p.options.OnExit(control.ExitCode)
			}
			continue
		}
		if p.options.OnData != nil {
			p.options.OnData(payload)
		}
	}
}

func (p *PtySession) SendInput(data []byte) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return websocket.Message.Send(p.conn, data)
}

func (p *PtySession) Resize(cols, rows int) error {
	data, err := json.Marshal(map[string]any{"type": "resize", "cols": cols, "rows": rows})
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return websocket.Message.Send(p.conn, data)
}

func (p *PtySession) Wait(ctx context.Context) error {
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *PtySession) Kill() error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := websocket.Message.Send(p.conn, []byte(`{"type":"kill"}`)); err != nil {
		_ = p.conn.Close()
		return err
	}
	return p.conn.Close()
}

func (p *PtySession) Close() error {
	return p.conn.Close()
}

func (p *PTY) Connect(pid int, options ...PtyCreateOptions) (*PtySession, error) {
	p.mu.Lock()
	session := p.sessions[pid]
	p.mu.Unlock()
	if session != nil {
		select {
		case <-session.done:
		default:
			return session, nil
		}
	}
	active := PtyCreateOptions{}
	if len(options) > 0 {
		active = options[0]
	}
	return p.open(context.Background(), active, pid)
}

func (p *PTY) SendInput(pid int, data []byte) error {
	session, err := p.Connect(pid)
	if err != nil {
		return err
	}
	return session.SendInput(data)
}

func (p *PTY) Resize(pid, cols, rows int) error {
	session, err := p.Connect(pid)
	if err != nil {
		return err
	}
	return session.Resize(cols, rows)
}

func (p *PTY) Kill(pid int) error {
	session, err := p.Connect(pid)
	if err != nil {
		return err
	}
	err = session.Kill()
	p.mu.Lock()
	delete(p.sessions, pid)
	p.mu.Unlock()
	return err
}
