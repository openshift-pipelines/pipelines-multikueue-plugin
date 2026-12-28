package reconcilers

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/openshift-pipelines/pipelines-multikueue-plugin/internal/common"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	workv1 "open-cluster-management.io/api/work/v1"
	msav1beta1 "open-cluster-management.io/managed-serviceaccount/apis/authentication/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// multiKueueFinalizer holds a ManagedCluster open long enough for the addon to
// remove the hub records that exist only to serve it.
//
// The cleanup needs nothing from the object but its name, so in principle it
// could run after the fact. The finalizer is what makes it reliable: a
// controller that is restarting, or wedged, while the ManagedCluster is
// deleted never sees the deletion event, and nothing afterwards would bring
// the leftover MultiKueueCluster, Secret and MultiKueueConfig entry to its
// attention. Holding the object open turns a missed event into a delayed
// reconcile.
const multiKueueFinalizer = "multikueue.pipelines.openshift.io/cleanup"

// cleanupHub removes the hub-side records that exist only to serve
// clusterName, which is being detached.
//
// Nothing is removed from the managed cluster itself: the operators the addon
// installed there, and the Kueue integration in its TektonConfig, stay until
// someone removes them. A cluster is usually detached because it was
// destroyed, so the spoke is as often as not unreachable, and reaching for it
// from here means a teardown that is best-effort by construction, that holds
// the reconcile worker while it waits on an API server that may never answer,
// and that has to decide which of a spoke's shared operators and namespaces
// are the addon's to delete. None of that is wanted on the deletion path.
// Deleting the bootstrap ManifestWork is the one thing that still reaches the
// spoke, and only through OCM, which garbage-collects the RBAC it delivered.
//
// Every step is attempted and the failures are joined, so one object that is
// already gone does not leave the others behind.
func (r *MultiKueueReconciler) cleanupHub(ctx context.Context, clusterName string) error {
	var errs []error

	// Drop the cluster from the MultiKueueConfig before removing the
	// MultiKueueCluster it names, so the config never points at a cluster that
	// is no longer there.
	if err := r.removeFromMultiKueueConfig(ctx, clusterName); err != nil {
		errs = append(errs, err)
	}

	records := []client.Object{
		&kueuev1beta2.MultiKueueCluster{
			ObjectMeta: metav1.ObjectMeta{Name: clusterName},
		},
		// The kubeconfig Secret the MultiKueueCluster pointed at.
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: common.GetKueueOperatorNamespace(),
				Name:      clusterName,
			},
		},
		// Deleting the ManifestWork makes OCM garbage-collect the RBAC it
		// delivered to the spoke.
		&workv1.ManifestWork{
			ObjectMeta: metav1.ObjectMeta{Namespace: clusterName, Name: manifestWorkName},
		},
		&msav1beta1.ManagedServiceAccount{
			ObjectMeta: metav1.ObjectMeta{Namespace: clusterName, Name: msaName},
		},
	}

	for _, obj := range records {
		if err := r.deleteIfAddonOwned(ctx, obj); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// deleteIfAddonOwned deletes obj only when the addon created it.
//
// Each of these records is addressed by a name the addon derives from the
// cluster, not by anything that proves the addon put it there, and the names
// are ones a hub can plausibly already be using: ensureMSA adopts a
// ManagedServiceAccount that is already called pipelines-multikueue rather
// than creating its own, and a Secret named after the cluster can exist in
// the Kueue namespace before the addon ever runs. Deleting by name alone
// would let detaching one cluster remove resources that were never the
// addon's, with nothing to put them back.
//
// So the object is read first and left alone unless it carries the ownership
// label. The delete then names the exact object that was read, by UID, so a
// resource deleted and recreated by someone else in between is not caught by
// a decision made about its predecessor.
func (r *MultiKueueReconciler) deleteIfAddonOwned(ctx context.Context, obj client.Object) error {
	logger := log.FromContext(ctx).WithName("cleanupHub")

	kind := fmt.Sprintf("%T", obj)
	key := client.ObjectKeyFromObject(obj)

	if err := r.liveReader().Get(ctx, key, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("reading %s %s: %w", kind, key, err)
	}

	if !isAddonOwned(obj) {
		logger.Info("Hub resource was not created by the addon, leaving it in place",
			"Type", kind, "Namespace", obj.GetNamespace(), "Name", obj.GetName())
		return nil
	}

	uid := obj.GetUID()
	if err := client.IgnoreNotFound(r.Delete(ctx, obj, client.Preconditions{UID: &uid})); err != nil {
		return fmt.Errorf("deleting %s %s: %w", kind, key, err)
	}

	logger.Info("Deleted hub resource", "Type", kind,
		"Namespace", obj.GetNamespace(), "Name", obj.GetName())
	return nil
}

// removeFromMultiKueueConfig drops clusterName from the shared
// MultiKueueConfig's cluster list.
//
// This is an Update rather than a merge patch on purpose. The Clusters field is
// omitempty, so removing the last entry would serialise to an empty patch and
// silently leave the list as it was.
func (r *MultiKueueReconciler) removeFromMultiKueueConfig(ctx context.Context, clusterName string) error {
	logger := log.FromContext(ctx).WithName("removeFromMultiKueueConfig")

	cfg := &kueuev1beta2.MultiKueueConfig{}
	if err := r.liveReader().Get(ctx, types.NamespacedName{Name: MultiKueueConfigName}, cfg); err != nil {
		return client.IgnoreNotFound(err)
	}

	remaining := slices.DeleteFunc(slices.Clone(cfg.Spec.Clusters), func(c string) bool {
		return c == clusterName
	})
	if len(remaining) == len(cfg.Spec.Clusters) {
		return nil
	}

	logger.Info("Removing cluster from the MultiKueueConfig",
		"Name", clusterName, "MultiKueueConfig", MultiKueueConfigName)

	if len(remaining) == 0 && !isAddonOwned(cfg) {
		// A config the hub already had is shared with whoever made it. Emptying
		// the list is not an option — spec.clusters is required and non-empty —
		// so it is left naming the departing cluster, which is the lesser harm:
		// a stale entry an administrator can remove, rather than a deleted
		// object nothing can bring back.
		logger.Info("MultiKueueConfig was not created by the addon, leaving it in place",
			"MultiKueueConfig", MultiKueueConfigName)
		return nil
	}

	if len(remaining) == 0 {
		logger.Info("Deleting the MultiKueueConfig, its last cluster is going",
			"Name", clusterName, "MultiKueueConfig", MultiKueueConfigName)

		// Delete only the exact object that was read. Update refuses a stale
		// write on its own, but Delete would not: the read is cache-backed, so
		// a config that another reconcile has already extended with a live
		// cluster can still look empty here, and deleting it would strip that
		// cluster's routing. The preconditions turn such a read into a
		// conflict, which comes back as a requeue.
		if err := r.Delete(ctx, cfg, client.Preconditions{
			UID:             &cfg.UID,
			ResourceVersion: &cfg.ResourceVersion,
		}); err != nil {
			return fmt.Errorf("deleting MultiKueueConfig %q: %w", MultiKueueConfigName, err)
		}
	} else {
		cfg.Spec.Clusters = remaining
		if err := r.Update(ctx, cfg); err != nil {
			return fmt.Errorf("removing %q from MultiKueueConfig %q: %w", clusterName, MultiKueueConfigName, err)
		}
	}

	return nil
}
