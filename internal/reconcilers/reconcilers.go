package reconcilers

import (
	"context"
	"fmt"
	"time"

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
)

// +kubebuilder:rbac:groups="cluster.open-cluster-management.io",resources=managedclusters,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="cluster.open-cluster-management.io",resources=managedclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups="authentication.open-cluster-management.io",resources=managedserviceaccounts,verbs=get;list;watch;create;update;delete

type MultiKueueReconciler struct {
	client.Client
}

const (
	msaName = "pipelines-multikueue"
)

func (r *MultiKueueReconciler) SetupWithManager(mgr ctrl.Manager) error {
	utilruntime.Must(clusterv1.Install(mgr.GetScheme())) // Register for OCM
	utilruntime.Must(workv1.Install(mgr.GetScheme()))
	utilruntime.Must(cpv1alpha1.AddToScheme(mgr.GetScheme())) // Register for ClusterProfile
	utilruntime.Must(msav1beta1.AddToScheme(mgr.GetScheme())) // Register for ManagedServiceAccount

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
		// The teardown runs from the finalizer, while the object is still
		// there. By the time it has gone there is nothing left to act on.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// If managed cluster is local cluster then   return
	isLocalCluster := managedCluster.Labels["local-cluster"] == "true"

	if !managedCluster.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.finalizeManagedCluster(ctx, managedCluster, isLocalCluster)
	}

	if isLocalCluster {
		logger.Info("Skipping Local Cluster", "Namespace", req.Namespace, "Name", req.Name)
		return ctrl.Result{}, nil
	}

	logger.Info("Reconciling MultiKueue Cluster", "Namespace", req.Namespace, "Name", req.Name)
	clusterName := req.Name

	// Register the finalizer before anything is created. A cluster deleted
	// part-way through the bootstrap still has to be cleaned up, and a
	// finalizer added afterwards would miss exactly that window.
	if err := r.ensureFinalizer(ctx, managedCluster); err != nil {
		return ctrl.Result{}, err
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

// ensureFinalizer adds the cleanup finalizer to cluster if it is not already
// there.
func (r *MultiKueueReconciler) ensureFinalizer(ctx context.Context, cluster *clusterv1.ManagedCluster) error {
	if controllerutil.ContainsFinalizer(cluster, multiKueueFinalizer) {
		return nil
	}

	log.FromContext(ctx).Info("Adding cleanup finalizer", "Name", cluster.Name)

	patch := client.MergeFrom(cluster.DeepCopy())
	controllerutil.AddFinalizer(cluster, multiKueueFinalizer)
	return r.Patch(ctx, cluster, patch)
}

// finalizeManagedCluster runs the teardown for a ManagedCluster that is being
// deleted and then releases the finalizer so the object can go.
//
// The finalizer is only released once cleanup has returned without error. A
// failure leaves it in place and the error is returned, so the controller
// retries with backoff rather than dropping the remaining resources on the
// floor. Note that an unreachable spoke is not such a failure — see
// cleanupManagedCluster.
func (r *MultiKueueReconciler) finalizeManagedCluster(
	ctx context.Context,
	cluster *clusterv1.ManagedCluster,
	isLocalCluster bool,
) error {
	logger := log.FromContext(ctx)

	if !controllerutil.ContainsFinalizer(cluster, multiKueueFinalizer) {
		return nil
	}

	// A local cluster is skipped on the way in and never bootstrapped, so it
	// has nothing to tear down. Should one somehow carry the finalizer, it is
	// released without touching the cluster.
	if isLocalCluster {
		logger.Info("Skipping cleanup for Local Cluster", "Name", cluster.Name)
	} else if err := r.cleanupManagedCluster(ctx, cluster); err != nil {
		return err
	}

	logger.Info("Removing cleanup finalizer", "Name", cluster.Name)

	patch := client.MergeFrom(cluster.DeepCopy())
	controllerutil.RemoveFinalizer(cluster, multiKueueFinalizer)
	return r.Patch(ctx, cluster, patch)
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

func (r *MultiKueueReconciler) getManagedClusterClient(cluster *clusterv1.ManagedCluster, secret *corev1.Secret) (client.Client, error) {
	serverURL := cluster.Spec.ManagedClusterClientConfigs[0].URL
	token := secret.Data["token"]
	ca := secret.Data["ca.crt"]
	cfg := &rest.Config{
		Host:        serverURL,
		BearerToken: string(token),
		TLSClientConfig: rest.TLSClientConfig{
			CAData: ca,
		},
	}
	spokeClient, err := client.New(cfg, client.Options{Scheme: r.Scheme()})
	if err != nil {
		return spokeClient, err
	}
	return spokeClient, nil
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

func (r *MultiKueueReconciler) newSpokeClient(cluster *clusterv1.ManagedCluster, secret *corev1.Secret) (client.Client, error) {
	if len(cluster.Spec.ManagedClusterClientConfigs) == 0 {
		return nil, fmt.Errorf("managed cluster %q has no client config", cluster.Name)
	}

	cfg := &rest.Config{
		Host:        cluster.Spec.ManagedClusterClientConfigs[0].URL,
		BearerToken: string(secret.Data["token"]),
		TLSClientConfig: rest.TLSClientConfig{
			CAData: secret.Data["ca.crt"],
		},
	}

	return client.New(cfg, client.Options{
		Scheme: r.Scheme(),
	})
}
