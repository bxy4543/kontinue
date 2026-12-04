package hydrator

import (
	"context"
	"fmt"
	"os"
	"os/exec"

	"github.com/kontinue-sh/kontinue/internal/capturework"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

// CRIRuntimeDriver implements RuntimeDriver against real containerd CRI + kontinue-runsc / gVisor.
type CRIRuntimeDriver struct {
	runtimeClient runtimeapi.RuntimeServiceClient
	imageClient   runtimeapi.ImageServiceClient
	runscBin      string
	runscRoot     string
	volumeRootDir string
}

func NewCRIRuntimeDriver(rt runtimeapi.RuntimeServiceClient, img runtimeapi.ImageServiceClient, runscBin, runscRoot string) *CRIRuntimeDriver {
	if runscBin == "" {
		runscBin = "/usr/local/bin/kontinue-runsc"
	}
	if runscRoot == "" {
		runscRoot = "/run/containerd/runsc/k8s.io"
	}
	return &CRIRuntimeDriver{
		runtimeClient: rt,
		imageClient:   img,
		runscBin:      runscBin,
		runscRoot:     runscRoot,
		volumeRootDir: os.Getenv("KONTINUE_VOLUME_ROOT"),
	}
}

func (d *CRIRuntimeDriver) SwapAndStartSandboxContainer(ctx context.Context, opts SwapContainerOptions) (string, string, error) {
	if opts.RestoreMode == protocol.RestoreModeFilesystemOnly {
		return "", "", status.Error(codes.FailedPrecondition, "CRI driver cannot apply a filesystem restore layer")
	}
	if opts.BaseImage != "" {
		_, _ = d.imageClient.PullImage(ctx, &runtimeapi.PullImageRequest{
			Image: &runtimeapi.ImageSpec{Image: opts.BaseImage},
		})
	}
	if opts.Slot.PlaceholderID != "" {
		if err := stopAndRemoveContainer(ctx, d.runtimeClient, opts.Slot.PlaceholderID, 1); err != nil {
			return "", "", fmt.Errorf("remove placeholder container %s: %w", opts.Slot.PlaceholderID, err)
		}
	}

	labels := map[string]string{
		protocol.K8sLabelPodName:       opts.Slot.PodName,
		protocol.K8sLabelPodNamespace:  opts.Slot.PodNamespace,
		protocol.K8sLabelPodUID:        opts.Slot.PodUID,
		protocol.K8sLabelContainerName: protocol.ContainerNameSandbox,
	}
	if opts.Slot.ExpectedContainerHash != "" {
		labels[protocol.K8sLabelContainerHash] = opts.Slot.ExpectedContainerHash
	}
	volumeRoot := opts.VolumeRootDir
	if volumeRoot == "" {
		volumeRoot = d.volumeRootDir
	}
	var mounts []*runtimeapi.Mount
	for _, volume := range opts.Volumes {
		hostPath, err := prepareVolume(volumeRoot, volume)
		if err != nil {
			return "", "", err
		}
		mounts = append(mounts, &runtimeapi.Mount{HostPath: hostPath, ContainerPath: volume.MountPath, Readonly: volume.ReadOnly})
	}

	annotations := telemetry.InjectAnnotations(ctx, map[string]string{
		protocol.AnnotationSandboxID: opts.SandboxID,
	})
	if opts.RestoreViewDir != "" && opts.RestoreMode == protocol.RestoreModeMemory {
		annotations[protocol.GVisorAnnotationRestoreHostPath] = opts.RestoreViewDir
		annotations[protocol.GVisorAnnotationRestoreDirect] = "false"
	}

	createResp, err := d.runtimeClient.CreateContainer(ctx, &runtimeapi.CreateContainerRequest{
		PodSandboxId: opts.Slot.PodSandboxID,
		Config: &runtimeapi.ContainerConfig{
			Metadata:    &runtimeapi.ContainerMetadata{Name: protocol.ContainerNameSandbox, Attempt: 1},
			Image:       &runtimeapi.ImageSpec{Image: opts.BaseImage},
			Labels:      labels,
			Annotations: annotations,
			LogPath:     opts.Slot.LogPath,
			Mounts:      mounts,
			Envs: []*runtimeapi.KeyValue{
				{Key: "KTD_BOOTSTRAP_TOKEN", Value: opts.BootstrapToken},
				{Key: "KTD_INITIAL_ACCESS_TOKEN", Value: opts.AccessToken},
				{Key: "SANDBOX_ID", Value: opts.SandboxID},
			},
		},
		SandboxConfig: &runtimeapi.PodSandboxConfig{
			Metadata: &runtimeapi.PodSandboxMetadata{
				Name:      opts.Slot.PodName,
				Namespace: opts.Slot.PodNamespace,
				Uid:       opts.Slot.PodUID,
			},
		},
	})
	if err != nil {
		return "", "", err
	}

	if _, err := d.runtimeClient.StartContainer(ctx, &runtimeapi.StartContainerRequest{
		ContainerId: createResp.ContainerId,
	}); err != nil {
		return "", "", err
	}
	return createResp.ContainerId, fmt.Sprintf("%s:%d", opts.Slot.PodIP, protocol.DefaultKtdPort), nil
}

func (d *CRIRuntimeDriver) CheckpointSandboxContainer(ctx context.Context, containerID, rawOutputDir string) error {
	if err := os.MkdirAll(rawOutputDir, 0o700); err != nil {
		return err
	}
	args := []string{"--root=" + d.runscRoot, "checkpoint", "--compression=none", "--image-path=" + rawOutputDir, "--leave-running", containerID}

	cmd := exec.CommandContext(ctx, d.runscBin, args...)
	capturework.Inherit(ctx, cmd)
	cmd.Env = telemetry.InjectEnv(ctx, os.Environ())
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("runsc checkpoint %s: %w (%s)", containerID, err, string(out))
	}
	return nil
}

func (d *CRIRuntimeDriver) StopSandboxContainer(ctx context.Context, _ protocol.CarrierSlot, activeContainerID string) error {
	if activeContainerID == "" {
		return nil
	}
	return stopAndRemoveContainer(ctx, d.runtimeClient, activeContainerID, 2)
}

func stopAndRemoveContainer(ctx context.Context, runtimeClient runtimeapi.RuntimeServiceClient, containerID string, timeout int64) error {
	if _, err := runtimeClient.StopContainer(ctx, &runtimeapi.StopContainerRequest{ContainerId: containerID, Timeout: timeout}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("stop container %s: %w", containerID, err)
	}
	if _, err := runtimeClient.RemoveContainer(ctx, &runtimeapi.RemoveContainerRequest{ContainerId: containerID}); err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("remove container %s: %w", containerID, err)
	}
	return nil
}
