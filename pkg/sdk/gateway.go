package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

func (c *Client) sandboxJSON(ctx context.Context, sandbox *Sandbox, method, path string, input, output any) error {
	body, err := json.Marshal(input)
	if input == nil {
		body = nil
	}
	if err != nil {
		return err
	}
	_, err = c.sandboxRequest(ctx, sandbox, method, path, body, "application/json", output)
	return err
}

func (c *Client) sandboxBytes(ctx context.Context, sandbox *Sandbox, method, path string, body io.Reader, contentType string) ([]byte, error) {
	return c.sandboxRequest(ctx, sandbox, method, path, body, contentType, nil)
}

func (c *Client) sandboxRequest(ctx context.Context, sandbox *Sandbox, method, path string, body any, contentType string, output any) ([]byte, error) {
	var reader io.Reader
	switch value := body.(type) {
	case nil:
	case io.Reader:
		reader = value
	case []byte:
		reader = bytes.NewReader(value)
	default:
		return nil, fmt.Errorf("unsupported sandbox request body %T", body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.GatewayURL+path, reader)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("X-Kontinue-Sandbox-ID", sandbox.SandboxID)
	req.Header.Set("X-Kontinue-Token", sandbox.AccessToken)
	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var problem struct {
			Code    string `json:"code"`
			Message string `json:"error"`
		}
		_ = json.Unmarshal(raw, &problem)
		return nil, &APIError{Status: resp.StatusCode, Code: problem.Code, Message: problem.Message}
	}
	if output != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, output); err != nil {
			return nil, err
		}
	}
	return raw, nil
}
