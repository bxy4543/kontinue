package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/kontinue-sh/kontinue/internal/crishim"
	"github.com/kontinue-sh/kontinue/internal/noderpc"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("component", "kontinue-cri-shim"))
	var (
		rpcInsecure  = flag.Bool("node-rpc-insecure", false, "Use plaintext node RPC for local development")
		listenSock   = flag.String("listen-sock", "/run/kontinue/cri.sock", "CRI Unix socket exposed to Kubelet")
		upstreamSock = flag.String("upstream-sock", "/run/containerd/containerd.sock", "Upstream containerd CRI Unix socket")
		nodeID       = flag.String("node-id", os.Getenv("NODE_NAME"), "Kubernetes node name (defaults to hostname)")
		nodeGRPCAddr = flag.String("node-grpc", "127.0.0.1:9090", "Local kontinued NodeControlService gRPC address")
		adminSock    = flag.String("admin-sock", "/run/kontinue/cri-shim-admin.sock", "Local Unix socket for SlotMapper updates")
	)
	flag.Parse()

	if *nodeID == "" {
		*nodeID, _ = os.Hostname()
	}
	nodeRPC, err := noderpc.Load(noderpc.Shim, *nodeID, *rpcInsecure)
	if err != nil {
		slog.Error("configure node RPC", "error", err)
		os.Exit(1)
	}
	nodeCreds, err := nodeRPC.ClientCredentials(*nodeID)
	if err != nil {
		slog.Error("configure local worker identity", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	prov, _ := telemetry.Setup(ctx, telemetry.Config{ServiceName: "kontinue-cri-shim"})
	defer func() { _ = prov.Shutdown(context.Background()) }()

	upstreamConn, err := grpc.NewClient("unix://"+*upstreamSock,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(telemetry.UnaryClientInterceptor("kontinue-cri-shim")),
	)
	if err != nil {
		slog.Error("dial containerd", "address", *upstreamSock, "error", err)
		os.Exit(1)
	}
	defer upstreamConn.Close()

	nodeConn, err := grpc.NewClient(*nodeGRPCAddr,
		grpc.WithTransportCredentials(nodeCreds),
		grpc.WithUnaryInterceptor(telemetry.UnaryClientInterceptor("kontinue-cri-shim")),
	)
	if err != nil {
		slog.Error("dial kontinued", "address", *nodeGRPCAddr, "error", err)
		os.Exit(1)
	}
	defer nodeConn.Close()

	mapper := crishim.NewMapper()
	proxy := crishim.NewProxy(upstreamConn, protocol.NewNodeControlClient(nodeConn), mapper)

	for _, p := range []string{*listenSock, *adminSock} {
		_ = os.MkdirAll(filepath.Dir(p), 0o700)
		_ = os.Remove(p)
	}

	criLis, err := net.Listen("unix", *listenSock)
	if err != nil {
		slog.Error("listen", "address", *listenSock, "error", err)
		os.Exit(1)
	}
	adminLis, err := net.Listen("unix", *adminSock)
	if err != nil {
		slog.Error("listen", "address", *adminSock, "error", err)
		os.Exit(1)
	}

	grpcSrv := grpc.NewServer(grpc.UnaryInterceptor(telemetry.UnaryServerInterceptor("kontinue-cri-shim")))
	runtimeapi.RegisterRuntimeServiceServer(grpcSrv, proxy)
	runtimeapi.RegisterImageServiceServer(grpcSrv, proxy)

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+protocol.PathCarrierMetrics, proxy.CarrierMetrics)
	mux.Handle("/v1/shim/", mapper.HTTPHandler())
	mux.HandleFunc(protocol.PathDebugTraces, prov.Recorder().Handler())
	httpSrv := &http.Server{Handler: mux}

	go func() { _ = httpSrv.Serve(adminLis) }()
	go func() {
		slog.Info("listening", "address", *listenSock, "upstream", *upstreamSock)
		if err := grpcSrv.Serve(criLis); err != nil {
			slog.Error("grpc serve", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	grpcSrv.GracefulStop()
	_ = httpSrv.Close()
}
