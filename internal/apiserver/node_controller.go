package apiserver

import (
	"context"
	"fmt"
	"time"

	api "github.com/kontinue-sh/kontinue/pkg/apis/kontinue/v1alpha1"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// Read one policy snapshot per leader sweep. Older installations without
// the CRD keep the flag-based target. Other errors defer the sweep.
func (r *CarrierPoolReplenisher) poolPolicies(ctx context.Context) ([]api.SandboxPoolSpec, error) {
	if r.cfg.Pools == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	list, err := r.cfg.Pools.List(ctx, metav1.ListOptions{})
	// RBAC runs before routing. A pre-CRD installation may return 403
	// even when the API version does not exist. Only fall back if discovery
	// confirms absence, never when a policy may be hidden by permissions.
	if apierrors.IsForbidden(err) {
		_, discoveryErr := r.kube.Discovery().RESTClient().Get().AbsPath("/apis", api.GroupVersion.String()).DoRaw(ctx)
		if apierrors.IsNotFound(discoveryErr) {
			return nil, nil
		}
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var policies []api.SandboxPoolSpec
	for _, item := range list.Items {
		if item.GetDeletionTimestamp() != nil {
			continue
		}
		var pool api.SandboxPool
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(item.Object, &pool); err != nil {
			return nil, fmt.Errorf("decode SandboxPool %s: %w", item.GetName(), err)
		}
		policies = append(policies, pool.Spec)
	}
	return policies, nil
}

// Reconcile only workers with live heartbeats. NodeAvailable is checked
// again for every direct binding, including when no policy is installed.
func (r *CarrierPoolReplenisher) reconcileNode(ctx context.Context, id string, policies []api.SandboxPoolSpec) {
	target := r.TargetIdlePerNode()
	if len(policies) > 0 {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		node, err := r.kube.CoreV1().Nodes().Get(readCtx, id, metav1.GetOptions{})
		cancel()
		if err != nil || !carrierNodeEligible(node) {
			return
		}
		// Overlapping policies share the same inventory, so satisfy the largest.
		matched := false
		for _, p := range policies {
			if labels.SelectorFromSet(p.NodeSelector).Matches(labels.Set(node.Labels)) && (!matched || int(p.TargetIdlePerNode) > target) {
				target = int(p.TargetIdlePerNode)
				matched = true
			}
		}
	}
	if target == 0 {
		return
	}
	idle, err := r.catalog.CountIdleSlots(ctx, id, protocol.DefaultCarrierTier)
	if err == nil && idle < target {
		r.createSpares(ctx, id, protocol.DefaultCarrierTier, target-idle, true)
	}
}
