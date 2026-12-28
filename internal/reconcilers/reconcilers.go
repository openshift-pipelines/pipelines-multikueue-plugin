package reconcilers

import (
	"context"
	"fmt"
	"time"

	kueuev1 "github.com/openshift/kueue-operator/pkg/apis/kueueoperator/v1"
	operatorsv1 "github.com/operator-framework/api/pkg/operators/v1"
	olm "github.com/operator-framework/api/pkg/operators/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	clusterv1 "open-cluster-management.io/api/cluster/v1"
	workv1 "open-cluster-management.io/api/work/v1"
	msav1beta1 "open-cluster-management.io/managed-serviceaccount/apis/authentication/v1beta1"
	cpv1alpha1 "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// The only writes the addon makes to a ManagedCluster are the two finalizer
// edits, and both go through Patch, so patch is the verb that authorises them;
// update would cover a PUT the controller never sends. Editing
// metadata.finalizers needs no grant on the managedclusters/finalizers
// subresource either: that one governs OwnerReferencesPermissionEnforcement,
// and would only be needed to create an object owned by a ManagedCluster with
// blockOwnerDeletion set, which the addon never does.
// +kubebuilder:rbac:groups="cluster.open-cluster-management.io",resources=managedclusters,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="authentication.open-cluster-management.io",resources=managedserviceaccounts,verbs=get;list;watch;create;update;delete

type MultiKueueReconciler struct {
	client.Client

	// APIReader reads straight from the API server, bypassing the manager's
	// cache. SetupWithManager fills it in; a nil one falls back to the cached
	// client, which is what the unit tests run with.
	APIReader client.Reader
}

// liveReader returns a reader that cannot answer from a stale cache.
//
// Ownership decisions on the deletion path are read first and acted on
// destructively, which is exactly where a cache that is a moment behind does
// the most damage: a Secret the addon created and someone has since replaced
// still reads as the addon's. The delete preconditions make that a conflict
// rather than a loss, but reading live means the question is usually answered
// correctly in the first place.
func (r *MultiKueueReconciler) liveReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

const (
	msaName = "pipelines-multikueue"
)

// SetupWithManager registers every API the addon touches, on the hub and on a
// managed cluster alike, and wires up the controller.
//
// All of it happens here, before the manager starts. A runtime.Scheme is only
// safe for concurrent use once registration has finished, and the clients
// built for the spokes share the manager's scheme, so registering a type from
// inside a reconcile would write that map while the cache's goroutines read
// it.
func (r *MultiKueueReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}

	scheme := mgr.GetScheme()

	utilruntime.Must(clusterv1.Install(scheme)) // Register for OCM
	utilruntime.Must(workv1.Install(scheme))
	utilruntime.Must(cpv1alpha1.AddToScheme(scheme)) // Register for ClusterProfile
	utilruntime.Must(msav1beta1.AddToScheme(scheme)) // Register for ManagedServiceAccount

	// Reached only through a spoke client, but the scheme behind those is this
	// one.
	utilruntime.Must(olm.AddToScheme(scheme))         // Subscriptions and CSVs
	utilruntime.Must(operatorsv1.AddToScheme(scheme)) // OperatorGroups
	utilruntime.Must(kueuev1.AddToScheme(scheme))     // The Kueue operator's CR
	utilruntime.Must(kueuev1beta2.AddToScheme(scheme))

	return ctrl.NewControllerManagedBy(mgr).
		For(&clusterv1.ManagedCluster{}).
		Watches(
			&msav1beta1.ManagedServiceAccount{},
			handler.EnqueueRequestsFromMapFunc(r.managedServiceAccountToManagedCluster),
		).
		Watches(
			&corev1.Secret{},
			handler.EnqueueRequestsFromMapFunc(r.secretToManagedCluster),
		).
		Complete(r)
}

func (r *MultiKueueReconciler) managedServiceAccountToManagedCluster(
	ctx context.Context,
	obj client.Object,
) []reconcile.Request {
	msa, ok := obj.(*msav1beta1.ManagedServiceAccount)
	if !ok {
		return nil
	}

	return []reconcile.Request{
		{
			NamespacedName: types.NamespacedName{
				Name: msa.Namespace,
			},
		},
	}
}

func (r *MultiKueueReconciler) secretToManagedCluster(
	ctx context.Context,
	obj client.Object,
) []reconcile.Request {

	secret, ok := obj.(*corev1.Secret)
	if !ok {
		return nil
	}

	for _, owner := range secret.OwnerReferences {
		if owner.APIVersion == msav1beta1.GroupVersion.String() &&
			owner.Kind == "ManagedServiceAccount" && owner.Name == "multikueue" {
			return []reconcile.Request{
				{
					NamespacedName: types.NamespacedName{
						Name: secret.Namespace,
					},
				},
			}
		}
	}

	return nil
}

func (r *MultiKueueReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	managedCluster := &clusterv1.ManagedCluster{}
	if err := r.Get(ctx, req.NamespacedName, managedCluster); err != nil {
		// The cleanup runs from the finalizer, while the object is still
		// there. By the time it has gone there is nothing left to act on.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// If managed cluster is local cluster then   return
	isLocalCluster := managedCluster.Labels["local-cluster"] == "true"
	if isLocalCluster {
		// Nothing was ever bootstrapped for it, so there is nothing to clean
		// up. One relabelled after the fact can still carry the finalizer
		// though, and skipping a deleting object that holds it would hang the
		// deletion for good.
		if !managedCluster.DeletionTimestamp.IsZero() {
			return requeueOnConflict(r.releaseFinalizer(ctx, req.Name))
		}

		logger.Info("Skipping Local Cluster", "Namespace", req.Namespace, "Name", req.Name)
		return ctrl.Result{}, nil
	}

	if !managedCluster.DeletionTimestamp.IsZero() {
		return requeueOnConflict(r.finalizeManagedCluster(ctx, managedCluster))
	}

	logger.Info("Reconciling MultiKueue Cluster", "Namespace", req.Namespace, "Name", req.Name)
	clusterName := req.Name

	// Register the finalizer before anything is created. A cluster deleted
	// part-way through the bootstrap still has to be cleaned up, and a
	// finalizer added afterwards would miss exactly that window.
	if err := r.ensureFinalizer(ctx, managedCluster); err != nil {
		return requeueOnConflict(err)
	}

	err := r.ensureMSA(ctx, clusterName)
	if err != nil {
		return ctrl.Result{}, err
	}

	secret, err := r.getMSASecret(ctx, clusterName)
	if err != nil {
		return ctrl.Result{}, err
	}

	if secret == nil {
		// Wait until MSA controller creates the Secret.
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	kueueSecret, err := r.ensureKubeConfigSecret(ctx, managedCluster, secret)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Create Bootstrap Manifest on managedCluster.
	// ACM does not expose the kubeconfig directly so work with managedClusterClient we need to create a Bootstep Role
	//	and RoleBinding we can Perform other operations using managedClusterClient with ManagedServiceAccount
	if err := r.ensureBootstrapManifestWork(ctx, managedCluster.Name); err != nil {
		return ctrl.Result{}, err
	}

	// Ensure all the required operators are installed on managed Cluster
	if err := r.ensureBootstrapOperators(ctx, managedCluster, secret); err != nil {
		return ctrl.Result{}, err
	}

	// secret.Name is the Secret to reference in MultiKueueCluster
	return ctrl.Result{}, r.ensureMultiKueueCluster(ctx, clusterName, kueueSecret)

	//return ctrl.Result{}, nil

}

// conflictRequeue is how long to wait before re-running a reconcile that lost
// an optimistic-locking race.
const conflictRequeue = 2 * time.Second

// requeueOnConflict turns a stale-read conflict into a quiet requeue.
//
// A conflict says only that this pass worked from a copy the API server has
// since moved past, which is ordinary traffic rather than a reconcile failure
// worth logging as an error. The refreshed object is already on its way into
// the cache, so the next pass starts from what the server actually holds.
func requeueOnConflict(err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: conflictRequeue}, nil
	}
	return ctrl.Result{}, err
}

// finalizerPatch builds the patch for a finalizer edit on cluster.
//
// The optimistic lock is what keeps the edit from trampling other controllers'
// finalizers. A merge patch replaces the finalizer list wholesale instead of
// naming the single entry that changed, so it carries whatever list the copy
// in hand happened to hold. That copy comes from a watch-backed cache: while a
// ManagedCluster is being deleted, OCM's own controllers are dropping their
// finalizers one after another, and a cache that is a moment behind still
// lists entries the server has already removed. Sending that list back asks
// for them to be put on again, which the API server refuses outright:
//
//	metadata.finalizers: Forbidden: no new finalizers can be added if the
//	object is being deleted
//
// With the resourceVersion attached, a stale patch is rejected as a conflict
// instead. Nothing is written, and the watch event that brings the cache up to
// date re-triggers the reconcile, which then patches the current list.
func finalizerPatch(cluster *clusterv1.ManagedCluster) client.Patch {
	return client.MergeFromWithOptions(cluster.DeepCopy(), client.MergeFromWithOptimisticLock{})
}

// ensureFinalizer adds the cleanup finalizer to cluster if it is not already
// there.
func (r *MultiKueueReconciler) ensureFinalizer(ctx context.Context, cluster *clusterv1.ManagedCluster) error {
	if controllerutil.ContainsFinalizer(cluster, multiKueueFinalizer) {
		return nil
	}

	log.FromContext(ctx).Info("Adding cleanup finalizer", "Name", cluster.Name)

	patch := finalizerPatch(cluster)
	controllerutil.AddFinalizer(cluster, multiKueueFinalizer)
	return r.Patch(ctx, cluster, patch)
}

// releaseFinalizer drops the cleanup finalizer from the ManagedCluster named
// name, so the object can finish deleting.
//
// The object is re-read rather than reusing the copy the cleanup ran against.
// Cleanup deletes several hub resources, and OCM's own controllers are
// dropping their finalizers from this object the whole time, so the list it
// started from is easily out of date by the time it returns; patching from a
// fresh read keeps that window to a minimum. Anything that still slips
// through is caught by the optimistic lock in finalizerPatch.
func (r *MultiKueueReconciler) releaseFinalizer(ctx context.Context, name string) error {
	cluster := &clusterv1.ManagedCluster{}
	if err := r.Get(ctx, types.NamespacedName{Name: name}, cluster); err != nil {
		// Already gone: the finalizer went with it.
		return client.IgnoreNotFound(err)
	}

	if !controllerutil.ContainsFinalizer(cluster, multiKueueFinalizer) {
		return nil
	}

	log.FromContext(ctx).Info("Removing cleanup finalizer", "Name", name)

	patch := finalizerPatch(cluster)
	controllerutil.RemoveFinalizer(cluster, multiKueueFinalizer)
	return r.Patch(ctx, cluster, patch)
}

// finalizeManagedCluster cleans up after a ManagedCluster that is being
// deleted and then releases the finalizer so the object can go.
//
// The finalizer is only released once cleanup has returned without error. A
// failure leaves it in place and the error is returned, so the controller
// retries with backoff rather than dropping the remaining hub records on the
// floor.
func (r *MultiKueueReconciler) finalizeManagedCluster(ctx context.Context, cluster *clusterv1.ManagedCluster) error {
	if !controllerutil.ContainsFinalizer(cluster, multiKueueFinalizer) {
		return nil
	}

	if err := r.cleanupHub(ctx, cluster.Name); err != nil {
		return err
	}

	return r.releaseFinalizer(ctx, cluster.Name)
}

func (r *MultiKueueReconciler) ensureMSA(ctx context.Context, clusterName string) error {
	logger := log.FromContext(ctx)
	logger.Info("Ensuring MSA for cluster", "Name", clusterName)
	msa := &msav1beta1.ManagedServiceAccount{}

	key := types.NamespacedName{
		Namespace: clusterName,
		Name:      msaName,
	}

	err := r.Get(ctx, key, msa)
	if apierrors.IsNotFound(err) {
		msa = &msav1beta1.ManagedServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: clusterName,
				Name:      msaName,
			},
		}

		_, err = controllerutil.CreateOrUpdate(ctx, r.Client, msa, func() error {
			stampOwnershipOnCreate(msa)
			msa.Spec.TTLSecondsAfterCreation = ptr.To(int32(86400))
			msa.Spec.Rotation = msav1beta1.ManagedServiceAccountRotation{
				Validity: metav1.Duration{
					Duration: time.Hour * 24,
				},
			}
			return nil
		})

		return err
	}
	return err
}

func (r *MultiKueueReconciler) getMSASecret(ctx context.Context, clusterName string) (*corev1.Secret, error) {
	logger := log.FromContext(ctx)
	logger.Info("Getting MSA Secret for cluster", "Name", clusterName)

	msa := &msav1beta1.ManagedServiceAccount{}
	err := r.Get(ctx, types.NamespacedName{
		Namespace: clusterName,
		Name:      msaName,
	}, msa)
	if err != nil {
		return nil, err
	}

	if msa.Status.TokenSecretRef == nil {
		return nil, nil
	}

	secret := &corev1.Secret{}
	err = r.Get(ctx, types.NamespacedName{
		Namespace: clusterName,
		Name:      msa.Status.TokenSecretRef.Name,
	}, secret)

	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	return secret, err
}

func (r *MultiKueueReconciler) ensureBootstrapOperators(ctx context.Context, cluster *clusterv1.ManagedCluster, secret *corev1.Secret) error {
	logger := log.FromContext(ctx)
	spokeClient, err := r.newSpokeClient(cluster, secret)
	if err != nil {
		return err
	}

	bootstrap := &ClusterBootstrap{
		Client:      spokeClient,
		ClusterRole: ClusterRoleSpoke,
	}
	logger.Info("Installing Operators on Managed Cluster at Start", "Name", cluster.Name)

	return bootstrap.bootstrap(ctx)

}

// spokeRequestTimeout caps a single call to a managed cluster's API server.
//
// Without it, rest.Config leaves the HTTP client with no deadline of its own.
// Dialling a host that is simply gone fails soon enough, but a spoke that
// completes the TCP handshake and then never answers — a load balancer still
// standing in front of a cluster that is not — holds the request open for as
// long as the connection survives. The controller runs one reconcile at a
// time, so that one call stalls every other ManagedCluster behind it.
const spokeRequestTimeout = 30 * time.Second

func (r *MultiKueueReconciler) newSpokeClient(cluster *clusterv1.ManagedCluster, secret *corev1.Secret) (client.Client, error) {
	if len(cluster.Spec.ManagedClusterClientConfigs) == 0 {
		return nil, fmt.Errorf("managed cluster %q has no client config", cluster.Name)
	}

	return client.New(spokeRESTConfig(cluster, secret), client.Options{
		Scheme: r.Scheme(),
	})
}

// spokeRESTConfig describes how to reach cluster with the credentials in
// secret. The caller has already checked that the cluster advertises a client
// config.
func spokeRESTConfig(cluster *clusterv1.ManagedCluster, secret *corev1.Secret) *rest.Config {
	return &rest.Config{
		Host:        cluster.Spec.ManagedClusterClientConfigs[0].URL,
		BearerToken: string(secret.Data["token"]),
		TLSClientConfig: rest.TLSClientConfig{
			CAData: secret.Data["ca.crt"],
		},
		Timeout: spokeRequestTimeout,
	}
}
