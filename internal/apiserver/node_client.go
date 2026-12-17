package apiserver

import (
	"context"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

func (s *Server) broadcastL1Prewarm(ctx context.Context, snapshotID string) {
	snapshot, err := s.cfg.Meta.GetSnapshot(ctx, snapshotID)
	if err != nil {
		return
	}
	nodes, err := s.cfg.Catalog.ListHealthyNodes(ctx)
	if err != nil {
		return
	}
	for _, n := range nodes {
		if n.ArenaPressure {
			continue
		}
		if nc, cErr := s.nodeClient(ctx, n.NodeID, n.GRPCAddr); cErr == nil {
			_, _ = nc.PrewarmTemplate(ctx, &protocol.PrewarmTemplateRequest{
				SnapshotID:     snapshotID,
				ManifestDigest: snapshot.ManifestDigest,
				PinInTmpfs:     true,
			})
		}
	}
}

func (s *Server) lookupNodeKubeletPort(ctx context.Context, nodeID string) int {
	nodes, _ := s.cfg.Catalog.ListHealthyNodes(ctx)
	for _, n := range nodes {
		if n.NodeID == nodeID && n.KubeletPort > 0 {
			return n.KubeletPort
		}
	}
	return 10250
}

type workerEndpoint struct{ node, address string }

func (s *Server) nodeClient(ctx context.Context, node, addr string) (*protocol.NodeControlClient, error) {
	cc, err := s.nodeConnection(node, addr)
	if err != nil {
		return nil, err
	}
	if cc.GetState() != connectivity.Ready {
		// A heartbeat may outlive a daemon. Bound the reconnect wait independently
		// of the subsequent hydrate or checkpoint, which can legitimately run longer.
		wait, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		for {
			state := cc.GetState()
			if state == connectivity.Ready {
				break
			}
			if state == connectivity.Idle {
				cc.Connect()
			}
			if state == connectivity.Shutdown || !cc.WaitForStateChange(wait, state) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, status.Error(codes.Unavailable, "worker RPC is unavailable")
			}
		}
	}
	return protocol.NewNodeControlClient(cc), nil
}

func (s *Server) nodeConnection(node, addr string) (*grpc.ClientConn, error) {
	s.nodeConnMu.Lock()
	defer s.nodeConnMu.Unlock()
	target := workerEndpoint{node: node, address: addr}
	if cc, ok := s.nodeConns[target]; ok {
		return cc, nil
	}
	creds, err := s.cfg.NodeRPC.ClientCredentials(node)
	if err != nil {
		return nil, err
	}
	retry := backoff.DefaultConfig
	retry.MaxDelay = 2 * time.Second
	cc, err := grpc.NewClient(addr,
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: retry, MinConnectTimeout: 5 * time.Second}),
		grpc.WithTransportCredentials(creds),
		grpc.WithUnaryInterceptor(telemetry.UnaryClientInterceptor("kontinue-apiserver")),
		grpc.WithStreamInterceptor(telemetry.StreamClientInterceptor("kontinue-apiserver")),
	)
	if err != nil {
		return nil, err
	}
	s.nodeConns[target] = cc
	return cc, nil
}
