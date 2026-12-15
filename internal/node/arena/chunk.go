package arena

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
	"lukechampine.com/blake3"
)

// chunkAndDiffGo is the pure-Go 2MiB Blake3 fallback matching crates/kontinue-arena byte-for-byte.
func (m *Manager) chunkAndDiffGo(ctx context.Context, opts IngestOptions, parent *protocol.SnapshotManifest) (*protocol.SnapshotManifest, error) {
	parentSet := make(map[string]bool)
	if parent != nil {
		for _, ch := range parent.Chunks {
			if ch.Blake3Hash != "" {
				parentSet[ch.Blake3Hash] = true
			}
		}
	}

	stageArtifact := func(name string) (string, int64, error) {
		src, err := os.Open(filepath.Join(opts.RawCheckpointDir, name))
		if errors.Is(err, os.ErrNotExist) {
			return "", 0, nil
		}
		if err != nil {
			return "", 0, err
		}
		defer src.Close()
		stop := context.AfterFunc(ctx, func() { _ = src.Close() })
		defer stop()
		hash := blake3.New(32, nil)
		var size int64
		dst := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(opts.SnapshotID, name))
		err = writeAtomic(dst, func(f *os.File) error {
			var err error
			size, err = io.Copy(io.MultiWriter(f, hash), src)
			return errors.Join(err, ctx.Err())
		})
		if err != nil {
			return "", 0, err
		}
		return hex.EncodeToString(hash.Sum(nil)), size, nil
	}

	ckptH, ckptSz, err := stageArtifact(protocol.GVisorCheckpointImg)
	if err != nil {
		return nil, err
	}
	metaH, metaSz, err := stageArtifact(protocol.GVisorPagesMetaImg)
	if err != nil {
		return nil, err
	}
	rootfsH, rootfsSz, err := stageArtifact(protocol.RootfsUpperTar)
	if err != nil {
		return nil, err
	}

	pagesPath := filepath.Join(opts.RawCheckpointDir, protocol.GVisorPagesImg)
	var chunks []protocol.ChunkRef
	var totalSz, dirtyBytes int64
	var dirtyCnt, reusedCnt, zeroCnt int32
	includeMem := false

	if f, openErr := os.Open(pagesPath); openErr == nil {
		includeMem = true
		defer f.Close()
		buf := make([]byte, protocol.DefaultChunkSize)
		var idx uint32
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			n, rErr := io.ReadFull(f, buf)
			if rErr == io.EOF {
				break
			}
			if rErr != nil && rErr != io.ErrUnexpectedEOF {
				return nil, rErr
			}
			slice := buf[:n]
			off := totalSz
			totalSz += int64(n)

			allZero := true
			for _, b := range slice {
				if b != 0 {
					allZero = false
					break
				}
			}
			if allZero {
				zeroCnt++
				chunks = append(chunks, protocol.ChunkRef{
					Index:     idx,
					Offset:    off,
					Length:    int32(n),
					ZeroChunk: true,
				})
			} else {
				sum := blake3.Sum256(slice)
				h := hex.EncodeToString(sum[:])
				reused := parentSet[h]
				chunkFile := filepath.Join(m.cfg.L2CASDir, storage.ChunkKey(h))
				if !reused {
					dirtyCnt++
					dirtyBytes += int64(n)
				} else {
					reusedCnt++
				}
				// Lineage controls dirty-byte accounting. Any verified CAS object
				// can supply these bytes, including one from an unrelated capture.
				if verifyLocalCheckpointBlob(chunkFile, checkpointBlob{key: h, hash: h, size: int64(n)}) != nil {
					if err := writeAtomicFile(chunkFile, slice); err != nil {
						return nil, err
					}
				}
				chunks = append(chunks, protocol.ChunkRef{
					Index:            idx,
					Offset:           off,
					Length:           int32(n),
					Blake3Hash:       h,
					ReusedFromParent: reused,
				})
			}
			idx++
			if rErr == io.ErrUnexpectedEOF {
				break
			}
		}
	} else if !errors.Is(openErr, os.ErrNotExist) {
		return nil, openErr
	}

	mf := &protocol.SnapshotManifest{
		SchemaVersion:      1,
		SnapshotID:         opts.SnapshotID,
		Kind:               opts.Kind,
		TemplateID:         opts.TemplateID,
		BaseImage:          opts.BaseImage,
		ParentSnapshotID:   opts.ParentSnapshotID,
		CreatedAt:          time.Now().UTC(),
		IncludeMemory:      includeMem,
		ChunkSize:          protocol.DefaultChunkSize,
		CheckpointImgHash:  ckptH,
		CheckpointImgSize:  ckptSz,
		PagesMetaImgHash:   metaH,
		PagesMetaImgSize:   metaSz,
		PagesImgTotalSize:  totalSz,
		DirtyMemoryBytes:   dirtyBytes,
		DirtyChunkCount:    dirtyCnt,
		ReusedChunkCount:   reusedCnt,
		ZeroChunkCount:     zeroCnt,
		RootfsUpperTarHash: rootfsH,
		RootfsUpperTarSize: rootfsSz,
		Chunks:             chunks,
		OriginNodeID:       m.cfg.NodeID,
		OriginPeerAddr:     m.cfg.P2PAddr,
		Fingerprint:        opts.Fingerprint,
	}
	return mf, nil
}
