package reconcilers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/openshift-pipelines/pipelines-multikueue-plugin/internal/common"
	kueuev1 "github.com/openshift/kueue-operator/pkg/apis/kueueoperator/v1"
	operatorsv1 "github.com/operator-framework/api/pkg/operators/v1"
	olm "github.com/operator-framework/api/pkg/operators/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clusterv1 "open-cluster-management.io/api/cluster/v1"
	workv1 "open-cluster-management.io/api/work/v1"
	msav1beta1 "open-cluster-management.io/managed-serviceaccount/apis/authentication/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// multiKueueFinalizer holds a ManagedCluster open long enough for the addon to
// undo what it set up.
//
// The teardown has to run before the ManagedCluster object disappears, because
// everything needed to reach the spoke — its API server URL and the token
// Secret the ManagedServiceAccount issued — is reachable only while that object
// still exists. Once it is gone the spoke is unaddressable and anything left on
// it is orphaned for good.
const multiKueueFinalizer = "multikueue.pipelines.openshift.io/cleanup"

// cleanupManagedCluster tears down everything the addon put in place for a
// cluster that is going away.
//
// The spoke is cleaned first, while the credentials and the spoke-side RBAC
// that grant access to it are still in place; the hub-side records, which
// include both of those, go afterwards. Reversing the order would cut off
// access to the spoke before it had been cleaned.
//
// Spoke cleanup is best-effort. A ManagedCluster is usually deleted because the
// cluster was detached or destroyed, so an unreachable spoke is the normal case
// rather than an error: it is logged and hub cleanup carries on. Blocking on it
// would strand the ManagedCluster in Terminating until someone edited the
// finalizer out by hand.
func (r *MultiKueueReconciler) cleanupManagedCluster(ctx context.Context, cluster *clusterv1.ManagedCluster) error {
	logger := log.FromContext(ctx).WithName("cleanup")

	logger.Info("Cleaning up resources for deleted managed cluster", "Name", cluster.Name)

	// The spoke phase runs under a deadline of its own. Each individual call
	// is already capped by spokeRequestTimeout, but the teardown makes a dozen
	// of them, so an unresponsive spoke could still hold the single reconcile
	// worker for minutes on end and delay every other ManagedCluster. Once the
	// deadline passes the remaining calls fail immediately, which is the
	// outcome cleanupSpoke is already written to tolerate.
	//
	// Hub cleanup deliberately keeps the original context. It talks to the
	// local API server, it is the part that must not be skipped, and a spoke
	// that burned the whole budget must not take its deadline with it.
	spokeCtx, cancel := context.WithTimeout(ctx, spokeCleanupTimeout)
	defer cancel()

	if err := r.cleanupSpoke(spokeCtx, cluster); err != nil {
		logger.Error(err, "Spoke cleanup did not finish; continuing with hub cleanup",
			"Name", cluster.Name)
	}

	return r.cleanupHub(ctx, cluster.Name)
}

// spokeCleanupTimeout caps the whole spoke teardown, however many calls it
// takes. It is deliberately a small multiple of spokeRequestTimeout: long
// enough for a slow but living cluster to work through the steps, short enough
// that a dead one does not hold the reconcile worker while the finalizer it is
// blocking keeps a ManagedCluster in Terminating.
const spokeCleanupTimeout = 2 * time.Minute

// cleanupSpoke removes the addon's footprint from the managed cluster itself.
func (r *MultiKueueReconciler) cleanupSpoke(ctx context.Context, cluster *clusterv1.ManagedCluster) error {
	secret, err := r.getMSASecret(ctx, cluster.Name)
	if err != nil {
		return fmt.Errorf("reading the managed service account token for %q: %w", cluster.Name, err)
	}
	if secret == nil {
		return fmt.Errorf("no managed service account token for %q", cluster.Name)
	}

	spokeClient, err := r.newSpokeClient(cluster, secret)
	if err != nil {
		return fmt.Errorf("building a client for %q: %w", cluster.Name, err)
	}

	bootstrap := &ClusterBootstrap{
		Client:      spokeClient,
		ClusterRole: ClusterRoleSpoke,
	}

	return bootstrap.teardown(ctx)
}

// teardown undoes bootstrap.
//
// Every step runs even when an earlier one fails, and the failures are joined
// into the returned error. One resource that is already gone, or that a partial
// bootstrap never created, should not keep the rest in place.
func (b *ClusterBootstrap) teardown(ctx context.Context) error {
	utilruntime.Must(olm.AddToScheme(b.Scheme()))
	utilruntime.Must(operatorsv1.AddToScheme(b.Scheme()))
	utilruntime.Must(kueuev1.AddToScheme(b.Scheme()))

	logger := log.FromContext(ctx).WithName("teardown")
	logger.Info("Removing addon resources from cluster", "Cluster Role", b.ClusterRole)

	var errs []error

	if b.ClusterRole == ClusterRoleSpoke {
		if err := b.disableKueueInTektonConfig(ctx); err != nil {
			errs = append(errs, fmt.Errorf("disabling Kueue in the TektonConfig: %w", err))
		}
	}

	if err := b.deleteAddonKueue(ctx); err != nil {
		errs = append(errs, err)
	}

	if err := b.deleteOperators(ctx); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

// deleteAddonKueue removes the Kueue resource, but only when the addon created
// it.
//
// A Kueue the cluster already had is adopted on the way in — the addon adds the
// Tekton external framework to it and leaves it unstamped — so it belongs to
// whoever put it there and is left in place. Deleting it would take Kueue down
// for every other workload on the cluster.
func (b *ClusterBootstrap) deleteAddonKueue(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("deleteAddonKueue")

	kueue := &kueuev1.Kueue{}
	if err := b.Get(ctx, client.ObjectKey{Name: KueueResourceName}, kueue); err != nil {
		return client.IgnoreNotFound(err)
	}

	if !isAddonOwned(kueue) {
		logger.Info("Kueue was not created by the addon, leaving it in place",
			"Name", kueue.Name)
		return nil
	}

	logger.Info("Deleting the Kueue the addon created", "Name", kueue.Name)

	if err := client.IgnoreNotFound(b.Delete(ctx, kueue)); err != nil {
		return fmt.Errorf("deleting the Kueue resource: %w", err)
	}
	return nil
}

// deleteOperators uninstalls the operators the addon installed.
//
// Ownership is honoured in exactly the same direction as it is on the way in:
// a Subscription without the addon's managed-by label was already on the
// cluster when the addon arrived, or was installed by someone else, so its
// lifecycle is not the addon's to end. Those are left running, along with the
// OperatorGroup and Namespace around them.
//
// Deleting a Subscription on its own only stops future upgrades — OLM leaves
// the installed CSV, and the operator keeps running. The CSV it reports as
// installed is removed first so the operator actually goes away.
func (b *ClusterBootstrap) deleteOperators(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("deleteOperators")

	var errs []error
	var namespaces []string

	for _, op := range allOperators(b.ClusterRole) {
		sub, err := b.findSubscription(ctx, op.packageName)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if sub == nil {
			continue
		}

		if !isAddonOwned(sub) {
			logger.Info("Subscription was not installed by the addon, leaving it in place",
				"subscription", sub.Name, "Namespace", sub.Namespace)
			continue
		}

		if csv := sub.Status.InstalledCSV; csv != "" {
			installed := &olm.ClusterServiceVersion{
				ObjectMeta: metav1.ObjectMeta{Name: csv, Namespace: sub.Namespace},
			}
			if err := client.IgnoreNotFound(b.Delete(ctx, installed)); err != nil {
				errs = append(errs, fmt.Errorf("deleting CSV %s/%s: %w", sub.Namespace, csv, err))
			}
		}

		logger.Info("Uninstalling operator the addon installed",
			"subscription", sub.Name, "Namespace", sub.Namespace, "package", op.packageName)

		if err := client.IgnoreNotFound(b.Delete(ctx, sub)); err != nil {
			errs = append(errs, fmt.Errorf("deleting subscription %s/%s: %w", sub.Namespace, sub.Name, err))
			continue
		}

		if !slices.Contains(namespaces, sub.Namespace) {
			namespaces = append(namespaces, sub.Namespace)
		}
	}

	// Only namespaces an uninstalled operator was living in are considered, and
	// only when the addon created them. A namespace the cluster already had,
	// such as openshift-operators, is never stamped as addon-owned and so is
	// never deleted here.
	for _, ns := range namespaces {
		if err := b.deleteAddonOperatorGroups(ctx, ns); err != nil {
			errs = append(errs, err)
		}
		if err := b.deleteAddonNamespace(ctx, ns); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// deleteAddonOperatorGroups removes the OperatorGroups the addon created in
// namespace, leaving any the cluster already had.
func (b *ClusterBootstrap) deleteAddonOperatorGroups(ctx context.Context, namespace string) error {
	list := &operatorsv1.OperatorGroupList{}
	if err := b.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("listing operator groups in %s: %w", namespace, err)
	}

	var errs []error
	for i := range list.Items {
		og := &list.Items[i]
		if !isAddonOwned(og) {
			continue
		}
		if err := client.IgnoreNotFound(b.Delete(ctx, og)); err != nil {
			errs = append(errs, fmt.Errorf("deleting operator group %s/%s: %w", og.Namespace, og.Name, err))
		}
	}
	return errors.Join(errs...)
}

// deleteAddonNamespace deletes name only when the addon created it.
func (b *ClusterBootstrap) deleteAddonNamespace(ctx context.Context, name string) error {
	ns := &corev1.Namespace{}
	if err := b.Get(ctx, client.ObjectKey{Name: name}, ns); err != nil {
		return client.IgnoreNotFound(err)
	}

	if !isAddonOwned(ns) {
		return nil
	}

	if err := client.IgnoreNotFound(b.Delete(ctx, ns)); err != nil {
		return fmt.Errorf("deleting namespace %s: %w", name, err)
	}
	return nil
}

// cleanupHub removes the hub-side records that exist only to serve clusterName.
//
// As in teardown, every step is attempted and the failures are joined, so one
// object that is already gone does not leave the others behind.
func (r *MultiKueueReconciler) cleanupHub(ctx context.Context, clusterName string) error {
	logger := log.FromContext(ctx).WithName("cleanupHub")

	var errs []error

	// Drop the cluster from the MultiKueueConfig before removing the
	// MultiKueueCluster it names, so the config never points at a cluster that
	// is no longer there.
	if err := r.removeFromMultiKueueConfig(ctx, clusterName); err != nil {
		errs = append(errs, err)
	}

	owned := []client.Object{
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

	for _, obj := range owned {
		if err := client.IgnoreNotFound(r.Delete(ctx, obj)); err != nil {
			errs = append(errs, fmt.Errorf("deleting %T %s/%s: %w",
				obj, obj.GetNamespace(), obj.GetName(), err))
			continue
		}
		logger.Info("Deleted hub resource", "Type", fmt.Sprintf("%T", obj),
			"Namespace", obj.GetNamespace(), "Name", obj.GetName())
	}

	return errors.Join(errs...)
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
	if err := r.Get(ctx, types.NamespacedName{Name: MultiKueueConfigName}, cfg); err != nil {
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

	if len(remaining) == 0 {
		logger.Info("Removing MultiKueueConfig as this was remaining cluster in MultiKueueConfig", "Name", clusterName)
		if err := r.Delete(ctx, cfg, client.Preconditions{ResourceVersion: &cfg.ResourceVersion, UID: &cfg.UID}); err != nil {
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
