package arena

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

type ViewCloser interface {
	Close() error
}

type plainDirHandle struct {
	dir    string
	reader *LazyPageReader
}

func (h *plainDirHandle) Close() error {
	if h.reader != nil {
		if err := h.reader.Close(); err != nil {
			return err
		}
	}
	if h.dir != "" {
		return os.RemoveAll(h.dir)
	}
	return nil
}

func fallbackMaterializeDir(ctx context.Context, dir string, core *mountedCore, reader *LazyPageReader) error {
	for _, src := range core {
		if src.file == nil {
			continue
		}
		path := filepath.Join(dir, filepath.Base(src.blob.key))
		err := writeWithPageReclaim(ctx, reader.localCASDir, path, uint64(src.blob.size), func() error {
			dst, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
			if err != nil {
				return err
			}
			input := io.NewSectionReader(src.file, 0, src.blob.size)
			return errors.Join(storage.CopyVerifiedBlob(dst, input, src.blob.key, src.blob.hash, src.blob.size), dst.Close())
		})
		if err != nil {
			return err
		}
		reader.copiedBytes.Add(src.blob.size)
	}
	return materializePages(ctx, dir, reader)
}

func materializePages(ctx context.Context, dir string, reader *LazyPageReader) error {
	if err := reader.WarmAll(ctx); err != nil {
		return err
	}
	dst := filepath.Join(dir, protocol.GVisorPagesImg)
	src := reader.sparseFile.Name()
	if filepath.Dir(src) == dir {
		// A pin is built in one private directory. Rename its backing file
		// so materialization also works with exactly four tmpfs inodes.
		return os.Rename(src, dst)
	}
	if os.Link(src, dst) != nil {
		in, err := os.Open(src)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		n, copyErr := io.Copy(out, in)
		reader.copiedBytes.Add(n)
		err = errors.Join(copyErr, out.Close())
		if err != nil {
			return err
		}
	}
	return nil
}
