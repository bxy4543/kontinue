package arena

import (
	"archive/tar"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/storage"
)

// WriteCheckpointDescriptor supplies Kubelet's requested output on a replayed CRI call.
func (m *Manager) WriteCheckpointDescriptor(path string, mf *protocol.SnapshotManifest, uri string) error {
	localManifest := filepath.Join(m.cfg.L2CASDir, storage.ArtifactKey(mf.SnapshotID, protocol.ManifestFileName))
	return writeKubeletCheckpointTar(path, mf, uri, localManifest)
}

func writeKubeletCheckpointTar(tarPath string, mf *protocol.SnapshotManifest, manifestURI, localArenaPath string) error {
	desc := protocol.KubeletCheckpointDescriptor{
		SnapshotID:     mf.SnapshotID,
		ArenaLocalPath: localArenaPath,
		ManifestURI:    manifestURI,
		CreatedAt:      mf.CreatedAt,
		TotalBytes:     mf.PagesImgTotalSize + mf.CheckpointImgSize + mf.PagesMetaImgSize,
		DirtyBytes:     mf.DirtyMemoryBytes,
	}
	descRaw, err := json.MarshalIndent(desc, "", "  ")
	if err != nil {
		return err
	}
	mfRaw, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(tarPath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".checkpoint-*.tar")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	tw := tar.NewWriter(f)
	addEntry := func(name string, body []byte) error {
		if err := tw.WriteHeader(&tar.Header{
			Name:    name,
			Mode:    0o600,
			Size:    int64(len(body)),
			ModTime: mf.CreatedAt,
		}); err != nil {
			return err
		}
		_, err := tw.Write(body)
		return err
	}
	err = addEntry("kontinue-descriptor.json", descRaw)
	if err == nil {
		err = addEntry(protocol.ManifestFileName, mfRaw)
	}
	if err = errors.Join(err, tw.Close()); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), tarPath); err != nil {
		return err
	}
	return syncDirectory(dir)
}
