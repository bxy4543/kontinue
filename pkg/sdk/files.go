package sdk

import (
	"bytes"
	"context"
	"net/http"
	"net/url"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

type Filesystem struct {
	client  *Client
	sandbox *Sandbox
}

func (f *Filesystem) Read(ctx context.Context, path string) ([]byte, error) {
	return f.client.sandboxBytes(ctx, f.sandbox, http.MethodGet, protocol.PathFiles+"?path="+url.QueryEscape(path), nil, "")
}

func (f *Filesystem) Write(ctx context.Context, path string, content []byte) error {
	_, err := f.client.sandboxBytes(ctx, f.sandbox, http.MethodPut, protocol.PathFilesStream+"?path="+url.QueryEscape(path), bytes.NewReader(content), "application/octet-stream")
	return err
}

func (f *Filesystem) DownloadURL(ctx context.Context, path string, expiresInSeconds int64) (string, error) {
	result, err := f.client.CreateSignedFileURL(ctx, f.sandbox.SandboxID, path, "download", expiresInSeconds)
	if err != nil {
		return "", err
	}
	return result.URL, nil
}

func (f *Filesystem) UploadURL(ctx context.Context, path string, expiresInSeconds int64) (string, error) {
	result, err := f.client.CreateSignedFileURL(ctx, f.sandbox.SandboxID, path, "upload", expiresInSeconds)
	if err != nil {
		return "", err
	}
	return result.URL, nil
}

func (f *Filesystem) List(ctx context.Context, path string) ([]protocol.FileEntry, error) {
	var out []protocol.FileEntry
	err := f.client.sandboxJSON(ctx, f.sandbox, http.MethodGet, protocol.PathFilesList+"?path="+url.QueryEscape(path), nil, &out)
	return out, err
}

func (f *Filesystem) Stat(ctx context.Context, path string) (*protocol.FileInfo, error) {
	var out protocol.FileInfo
	err := f.client.sandboxJSON(ctx, f.sandbox, http.MethodGet, protocol.PathFilesInfo+"?path="+url.QueryEscape(path), nil, &out)
	return &out, err
}

func (f *Filesystem) Exists(ctx context.Context, path string) (bool, error) {
	_, err := f.Stat(ctx, path)
	if err == nil {
		return true, nil
	}
	if apiErr, ok := err.(*APIError); ok && apiErr.Status == http.StatusNotFound {
		return false, nil
	}
	return false, err
}

func (f *Filesystem) MakeDir(ctx context.Context, path string) error {
	return f.client.sandboxJSON(ctx, f.sandbox, http.MethodPost, protocol.PathFilesMkdir+"?path="+url.QueryEscape(path), nil, nil)
}

func (f *Filesystem) Remove(ctx context.Context, path string) error {
	return f.client.sandboxJSON(ctx, f.sandbox, http.MethodDelete, protocol.PathFiles+"?path="+url.QueryEscape(path), nil, nil)
}

func (f *Filesystem) Rename(ctx context.Context, oldPath, newPath string) error {
	return f.client.sandboxJSON(ctx, f.sandbox, http.MethodPost, protocol.PathFilesRename, protocol.FileRenameRequest{From: oldPath, To: newPath}, nil)
}
