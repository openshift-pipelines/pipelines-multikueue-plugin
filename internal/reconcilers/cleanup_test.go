package reconcilers

import (
	"context"
	"testing"
	"time"

	"github.com/openshift-pipelines/pipelines-multikueue-plugin/internal/common"
	kueuev1 "github.com/openshift/kueue-operator/pkg/apis/kueueoperator/v1"
	operatorsv1 "github.com/operator-framework/api/pkg/operators/v1"
	olm "github.com/operator-framework/api/pkg/operators/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "open-cluster-management.io/api/cluster/v1"
	workv1 "open-cluster-management.io/api/work/v1"
	msav1beta1 "open-cluster-management.io/managed-serviceaccount/apis/authentication/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// gone reports whether key no longer resolves to an object of the given type.
func gone(t *testing.T, c client.Client, obj client.Object, key types.NamespacedName) bool {
	t.Helper()

	err := c.Get(context.Background(), key, obj)
	if err == nil {
		return false
	}
	if !apierrors.IsNotFound(err) {
		t.Fatalf("Get(%v) error = %v, want NotFound or success", key, err)
	}
	return true
}

func TestEnsureFinalizerIsAddedOnce(t *testing.T) {
	ctx := context.Background()
	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	c := newFakeClient(t, cluster)
	r := &MultiKueueReconciler{Client: c}

	if err := r.ensureFinalizer(ctx, cluster); err != nil {
		t.Fatalf("ensureFinalizer() error = %v", err)
	}

	got := &clusterv1.ManagedCluster{}
	if err := c.Get(ctx, types.NamespacedName{Name: "cluster1"}, got); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	if !controllerutil.ContainsFinalizer(got, multiKueueFinalizer) {
		t.Fatalf("finalizers = %v, want %q among them", got.Finalizers, multiKueueFinalizer)
	}

	// A second pass must not stack a duplicate.
	if err := r.ensureFinalizer(ctx, got); err != nil {
		t.Fatalf("second ensureFinalizer() error = %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "cluster1"}, got); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	if len(got.Finalizers) != 1 {
		t.Errorf("finalizers = %v, want exactly one", got.Finalizers)
	}
}

// The finalizer has to be in place before the bootstrap creates anything, so a
// cluster deleted mid-bootstrap is still torn down.
func TestReconcileAddsFinalizerBeforeBootstrapping(t *testing.T) {
	ctx := context.Background()
	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	c := newFakeClient(t, cluster)
	r := &MultiKueueReconciler{Client: c}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster1"}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	got := &clusterv1.ManagedCluster{}
	if err := c.Get(ctx, types.NamespacedName{Name: "cluster1"}, got); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	if !controllerutil.ContainsFinalizer(got, multiKueueFinalizer) {
		t.Errorf("finalizers = %v, want %q among them", got.Finalizers, multiKueueFinalizer)
	}
}

// A local cluster is never bootstrapped, so it must not pick up a finalizer
// that would later run a teardown against the hub itself.
func TestReconcileLeavesLocalClusterAlone(t *testing.T) {
	ctx := context.Background()
	cluster := newManagedCluster("local-cluster")
	cluster.Labels = map[string]string{"local-cluster": "true"}
	c := newFakeClient(t, cluster)
	r := &MultiKueueReconciler{Client: c}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "local-cluster"}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	got := &clusterv1.ManagedCluster{}
	if err := c.Get(ctx, types.NamespacedName{Name: "local-cluster"}, got); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	if controllerutil.ContainsFinalizer(got, multiKueueFinalizer) {
		t.Errorf("finalizers = %v, want the local cluster left unfinalized", got.Finalizers)
	}
}

func TestRemoveFromMultiKueueConfig(t *testing.T) {
	for _, tc := range []struct {
		name    string
		start   []string
		remove  string
		want    []string
		wantCfg bool
	}{
		{
			name:    "removes one of several",
			start:   []string{"cluster1", "cluster2", "cluster3"},
			remove:  "cluster2",
			want:    []string{"cluster1", "cluster3"},
			wantCfg: true,
		},
		{
			// A MultiKueueConfig naming no clusters is not a configuration
			// anything can use, so the last cluster takes it with it.
			name:    "removes the config with its last entry",
			start:   []string{"cluster1"},
			remove:  "cluster1",
			want:    nil,
			wantCfg: false,
		},
		{
			name:    "leaves a cluster it does not name",
			start:   []string{"cluster1"},
			remove:  "other",
			want:    []string{"cluster1"},
			wantCfg: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := &kueuev1beta2.MultiKueueConfig{
				ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
				Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: tc.start},
			}
			c := newFakeClient(t, cfg)
			r := &MultiKueueReconciler{Client: c}

			if err := r.removeFromMultiKueueConfig(ctx, tc.remove); err != nil {
				t.Fatalf("removeFromMultiKueueConfig() error = %v", err)
			}

			key := types.NamespacedName{Name: MultiKueueConfigName}
			if !tc.wantCfg {
				if !gone(t, c, &kueuev1beta2.MultiKueueConfig{}, key) {
					t.Fatal("MultiKueueConfig still exists, want it gone with its last cluster")
				}
				return
			}

			got := &kueuev1beta2.MultiKueueConfig{}
			if err := c.Get(ctx, key, got); err != nil {
				t.Fatalf("MultiKueueConfig was not readable: %v", err)
			}
			if len(got.Spec.Clusters) != len(tc.want) {
				t.Fatalf("clusters = %v, want %v", got.Spec.Clusters, tc.want)
			}
			for i, want := range tc.want {
				if got.Spec.Clusters[i] != want {
					t.Errorf("clusters = %v, want %v", got.Spec.Clusters, tc.want)
					break
				}
			}
		})
	}
}

// A MultiKueueConfig that was never created is not an error: nothing in it
// refers to the cluster being removed.
func TestRemoveFromMultiKueueConfigTolaratesMissingConfig(t *testing.T) {
	ctx := context.Background()
	r := &MultiKueueReconciler{Client: newFakeClient(t)}

	if err := r.removeFromMultiKueueConfig(ctx, "cluster1"); err != nil {
		t.Errorf("removeFromMultiKueueConfig() error = %v, want nil when the config is absent", err)
	}
}

func TestCleanupHubRemovesEveryClusterScopedRecord(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	objs := []client.Object{
		&kueuev1beta2.MultiKueueConfig{
			ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
			Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"cluster1", "cluster2"}},
		},
		&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}},
		newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("x")}),
		&workv1.ManifestWork{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: manifestWorkName},
		},
		&msav1beta1.ManagedServiceAccount{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: msaName},
		},
		// A second cluster's records must survive.
		&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster2"}},
		newSecret(kueueNS, "cluster2", map[string][]byte{"kubeconfig": []byte("y")}),
	}

	c := newFakeClient(t, objs...)
	r := &MultiKueueReconciler{Client: c}

	if err := r.cleanupHub(ctx, "cluster1"); err != nil {
		t.Fatalf("cleanupHub() error = %v", err)
	}

	if !gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("MultiKueueCluster cluster1 still exists")
	}
	if !gone(t, c, &corev1.Secret{}, types.NamespacedName{Namespace: kueueNS, Name: "cluster1"}) {
		t.Error("kubeconfig Secret for cluster1 still exists")
	}
	if !gone(t, c, &workv1.ManifestWork{}, types.NamespacedName{Namespace: "cluster1", Name: manifestWorkName}) {
		t.Error("bootstrap ManifestWork for cluster1 still exists")
	}
	if !gone(t, c, &msav1beta1.ManagedServiceAccount{}, types.NamespacedName{Namespace: "cluster1", Name: msaName}) {
		t.Error("ManagedServiceAccount for cluster1 still exists")
	}

	cfg := &kueuev1beta2.MultiKueueConfig{}
	if err := c.Get(ctx, types.NamespacedName{Name: MultiKueueConfigName}, cfg); err != nil {
		t.Fatalf("MultiKueueConfig was not readable: %v", err)
	}
	if len(cfg.Spec.Clusters) != 1 || cfg.Spec.Clusters[0] != "cluster2" {
		t.Errorf("clusters = %v, want only cluster2", cfg.Spec.Clusters)
	}

	if gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster2"}) {
		t.Error("MultiKueueCluster cluster2 was deleted, want the other cluster untouched")
	}
	if gone(t, c, &corev1.Secret{}, types.NamespacedName{Namespace: kueueNS, Name: "cluster2"}) {
		t.Error("kubeconfig Secret for cluster2 was deleted, want the other cluster untouched")
	}
}

// Cleanup runs against whatever is actually there. A cluster torn down before
// the bootstrap finished leaves only some of these behind, and the missing
// ones must not stop the rest from being removed.
func TestCleanupHubTolaratesPartialState(t *testing.T) {
	ctx := context.Background()
	c := newFakeClient(t, &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster1"},
	})
	r := &MultiKueueReconciler{Client: c}

	if err := r.cleanupHub(ctx, "cluster1"); err != nil {
		t.Fatalf("cleanupHub() error = %v, want nil when most records are already gone", err)
	}
	if !gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("MultiKueueCluster cluster1 still exists")
	}
}

// addonOwnedKueue builds the Kueue resource as the addon creates it.
func addonOwnedKueue() *kueuev1.Kueue {
	kueue := &kueuev1.Kueue{ObjectMeta: metav1.ObjectMeta{Name: KueueResourceName}}
	setAddonOwnership(kueue)
	return kueue
}

// addonOwnedSub builds a Subscription the addon installed, with an installed
// CSV for OLM to have left behind.
func addonOwnedSub(namespace, pkg, csv string) *olm.Subscription {
	sub := &olm.Subscription{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: pkg},
		Spec:       &olm.SubscriptionSpec{Package: pkg, Channel: "stable"},
		Status:     olm.SubscriptionStatus{InstalledCSV: csv},
	}
	setAddonOwnership(sub)
	return sub
}

func TestTeardownUninstallsAddonOwnedOperators(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()
	certNS := common.GetCertManagerOperatorNamespace()

	kueueNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: kueueNS}}
	setAddonOwnership(kueueNamespace)
	kueueGroup := &operatorsv1.OperatorGroup{
		ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: kueueNS},
	}
	setAddonOwnership(kueueGroup)

	c := newFakeClient(t,
		addonOwnedSub(kueueNS, common.KueueOperatorPackage, "kueue-operator.v1.4.0"),
		&olm.ClusterServiceVersion{
			ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: "kueue-operator.v1.4.0"},
		},
		kueueNamespace,
		kueueGroup,
		addonOwnedKueue(),
		// cert-manager was already on the cluster: no ownership label.
		&olm.Subscription{
			ObjectMeta: metav1.ObjectMeta{Namespace: certNS, Name: common.CertManagerOperatorPackage},
			Spec:       &olm.SubscriptionSpec{Package: common.CertManagerOperatorPackage},
			Status:     olm.SubscriptionStatus{InstalledCSV: "cert-manager.v1.0.0"},
		},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: certNS}},
		newTektonConfig(TektonConfigName, map[string]any{"disabled": false}),
	)

	b := &ClusterBootstrap{Client: c, ClusterRole: ClusterRoleSpoke}
	if err := b.teardown(ctx); err != nil {
		t.Fatalf("teardown() error = %v", err)
	}

	// The addon's own operator goes, CSV included.
	if !gone(t, c, &olm.Subscription{}, types.NamespacedName{Namespace: kueueNS, Name: common.KueueOperatorPackage}) {
		t.Error("addon-installed Subscription still exists")
	}
	if !gone(t, c, &olm.ClusterServiceVersion{}, types.NamespacedName{Namespace: kueueNS, Name: "kueue-operator.v1.4.0"}) {
		t.Error("CSV of the addon-installed operator still exists, the operator would keep running")
	}
	if !gone(t, c, &operatorsv1.OperatorGroup{}, types.NamespacedName{Namespace: kueueNS, Name: kueueNS}) {
		t.Error("addon-created OperatorGroup still exists")
	}
	if !gone(t, c, &corev1.Namespace{}, types.NamespacedName{Name: kueueNS}) {
		t.Error("addon-created Namespace still exists")
	}
	if !gone(t, c, &kueuev1.Kueue{}, types.NamespacedName{Name: KueueResourceName}) {
		t.Error("Kueue resource still exists")
	}

	// Everything the addon only adopted stays put.
	if gone(t, c, &olm.Subscription{}, types.NamespacedName{Namespace: certNS, Name: common.CertManagerOperatorPackage}) {
		t.Error("cert-manager Subscription was deleted, want operators the addon did not install left alone")
	}
	if gone(t, c, &corev1.Namespace{}, types.NamespacedName{Name: certNS}) {
		t.Error("cert-manager Namespace was deleted, want namespaces the addon did not create left alone")
	}

	// The Tekton integration is switched back off.
	if !kueueBool(t, getTektonConfig(t, c, TektonConfigName), "disabled") {
		t.Error("spec.kueue.disabled = false, want the integration disabled again")
	}
}

// A Kueue the cluster already had is adopted, never owned. Deleting it would
// take Kueue down for every other workload on the spoke, so the teardown has
// to leave it — along with the operator running it.
func TestTeardownKeepsAdoptedKueue(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	c := newFakeClient(t,
		// No ownership label on either: both were already on the cluster.
		&kueuev1.Kueue{ObjectMeta: metav1.ObjectMeta{Name: KueueResourceName}},
		&olm.Subscription{
			ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: common.KueueOperatorPackage},
			Spec:       &olm.SubscriptionSpec{Package: common.KueueOperatorPackage},
			Status:     olm.SubscriptionStatus{InstalledCSV: "kueue-operator.v1.4.0"},
		},
		&olm.ClusterServiceVersion{
			ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: "kueue-operator.v1.4.0"},
		},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: kueueNS}},
		&operatorsv1.OperatorGroup{
			ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: kueueNS},
		},
		newTektonConfig(TektonConfigName, map[string]any{"disabled": false}),
	)

	b := &ClusterBootstrap{Client: c, ClusterRole: ClusterRoleSpoke}
	if err := b.teardown(ctx); err != nil {
		t.Fatalf("teardown() error = %v", err)
	}

	if gone(t, c, &kueuev1.Kueue{}, types.NamespacedName{Name: KueueResourceName}) {
		t.Error("adopted Kueue was deleted, want it left in place")
	}
	if gone(t, c, &olm.Subscription{}, types.NamespacedName{Namespace: kueueNS, Name: common.KueueOperatorPackage}) {
		t.Error("adopted Kueue Subscription was deleted, want it left in place")
	}
	if gone(t, c, &olm.ClusterServiceVersion{}, types.NamespacedName{Namespace: kueueNS, Name: "kueue-operator.v1.4.0"}) {
		t.Error("CSV of an adopted operator was deleted, want it left in place")
	}
	if gone(t, c, &operatorsv1.OperatorGroup{}, types.NamespacedName{Namespace: kueueNS, Name: kueueNS}) {
		t.Error("pre-existing OperatorGroup was deleted, want it left in place")
	}
	if gone(t, c, &corev1.Namespace{}, types.NamespacedName{Name: kueueNS}) {
		t.Error("pre-existing Namespace was deleted, want it left in place")
	}
}

// Ownership is decided per resource, so a cluster that had Kueue already but
// got its Pipelines operator from the addon loses only the latter.
func TestTeardownMixedOwnershipDeletesOnlyAddonResources(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()
	pipelinesNS := common.GetPipelinesOperatorNamespace()

	c := newFakeClient(t,
		// Pre-existing Kueue and its operator.
		&kueuev1.Kueue{ObjectMeta: metav1.ObjectMeta{Name: KueueResourceName}},
		&olm.Subscription{
			ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: common.KueueOperatorPackage},
			Spec:       &olm.SubscriptionSpec{Package: common.KueueOperatorPackage},
		},
		// Pipelines came from the addon.
		addonOwnedSub(pipelinesNS, common.PipelinesOperatorPackage, "pipelines.v1.24.0"),
		&olm.ClusterServiceVersion{
			ObjectMeta: metav1.ObjectMeta{Namespace: pipelinesNS, Name: "pipelines.v1.24.0"},
		},
		newTektonConfig(TektonConfigName, map[string]any{"disabled": false}),
	)

	b := &ClusterBootstrap{Client: c, ClusterRole: ClusterRoleSpoke}
	if err := b.teardown(ctx); err != nil {
		t.Fatalf("teardown() error = %v", err)
	}

	if gone(t, c, &kueuev1.Kueue{}, types.NamespacedName{Name: KueueResourceName}) {
		t.Error("adopted Kueue was deleted, want it left in place")
	}
	if gone(t, c, &olm.Subscription{}, types.NamespacedName{Namespace: kueueNS, Name: common.KueueOperatorPackage}) {
		t.Error("adopted Kueue Subscription was deleted, want it left in place")
	}
	if !gone(t, c, &olm.Subscription{}, types.NamespacedName{Namespace: pipelinesNS, Name: common.PipelinesOperatorPackage}) {
		t.Error("addon-installed Pipelines Subscription still exists")
	}
	if !gone(t, c, &olm.ClusterServiceVersion{}, types.NamespacedName{Namespace: pipelinesNS, Name: "pipelines.v1.24.0"}) {
		t.Error("CSV of the addon-installed Pipelines operator still exists")
	}
}

// A namespace the cluster already had, such as openshift-operators, carries no
// ownership label and must survive even when the operator inside it was the
// addon's.
func TestTeardownKeepsPreExistingNamespace(t *testing.T) {
	ctx := context.Background()
	pipelinesNS := common.GetPipelinesOperatorNamespace()

	c := newFakeClient(t,
		addonOwnedSub(pipelinesNS, common.PipelinesOperatorPackage, "pipelines.v1.24.0"),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: pipelinesNS}},
		newTektonConfig(TektonConfigName, map[string]any{"disabled": false}),
	)

	b := &ClusterBootstrap{Client: c, ClusterRole: ClusterRoleSpoke}
	if err := b.teardown(ctx); err != nil {
		t.Fatalf("teardown() error = %v", err)
	}

	if !gone(t, c, &olm.Subscription{}, types.NamespacedName{Namespace: pipelinesNS, Name: common.PipelinesOperatorPackage}) {
		t.Error("addon-installed Subscription still exists")
	}
	if gone(t, c, &corev1.Namespace{}, types.NamespacedName{Name: pipelinesNS}) {
		t.Errorf("namespace %s was deleted, want a pre-existing namespace left alone", pipelinesNS)
	}
}

// A spoke that answers nothing must not hold a reconcile open, so every call
// to it carries a deadline of its own.
func TestSpokeRESTConfigIsBounded(t *testing.T) {
	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	secret := newSecret("cluster1", "token", map[string][]byte{
		"token":  []byte("tok"),
		"ca.crt": []byte("ca"),
	})

	cfg := spokeRESTConfig(cluster, secret)

	if cfg.Timeout == 0 {
		t.Error("Timeout = 0, want every spoke request bounded")
	}
	if cfg.Host != "https://api.cluster1.example.com:6443" {
		t.Errorf("Host = %q, want the cluster's advertised URL", cfg.Host)
	}
	if cfg.BearerToken != "tok" {
		t.Errorf("BearerToken = %q, want the managed service account token", cfg.BearerToken)
	}
}

// The spoke phase runs under a deadline; hub cleanup must not inherit it. A
// spoke that burns the whole budget would otherwise take the hub's records
// down with it, and the finalizer would never be released.
func TestHubCleanupDoesNotInheritTheSpokeDeadline(t *testing.T) {
	ctx := context.Background()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	var deadlines []bool
	c := fake.NewClientBuilder().
		WithScheme(newTestScheme(t)).
		WithObjects(cluster, &kueuev1beta2.MultiKueueCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster1"},
		}).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				_, ok := ctx.Deadline()
				deadlines = append(deadlines, ok)
				return c.Delete(ctx, obj, opts...)
			},
		}).
		Build()
	r := &MultiKueueReconciler{Client: c}

	// No ManagedServiceAccount exists, so the spoke phase fails before it
	// deletes anything: every Delete recorded here belongs to hub cleanup.
	if err := r.cleanupManagedCluster(ctx, cluster); err != nil {
		t.Fatalf("cleanupManagedCluster() error = %v", err)
	}

	if len(deadlines) == 0 {
		t.Fatal("no hub resources were deleted, the test proves nothing")
	}
	for i, hasDeadline := range deadlines {
		if hasDeadline {
			t.Errorf("hub delete %d ran under a deadline, want the original context", i)
		}
	}
}

// An unreachable spoke is the normal case when a cluster has been destroyed.
// Hub cleanup still has to run and the finalizer still has to be released,
// otherwise the ManagedCluster is stuck in Terminating for good.
func TestFinalizeProceedsWhenSpokeIsUnreachable(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	c := newFakeClient(t,
		cluster,
		// No ManagedServiceAccount, so the spoke cannot be reached at all.
		&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}},
		&kueuev1beta2.MultiKueueConfig{
			ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
			Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"cluster1"}},
		},
		newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("x")}),
	)
	r := &MultiKueueReconciler{Client: c}

	if err := r.finalizeManagedCluster(ctx, cluster, false); err != nil {
		t.Fatalf("finalizeManagedCluster() error = %v, want the spoke failure swallowed", err)
	}

	if !gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("MultiKueueCluster still exists, hub cleanup did not run")
	}

	// cluster1 was the only cluster the config named, so it goes with it.
	if !gone(t, c, &kueuev1beta2.MultiKueueConfig{}, types.NamespacedName{Name: MultiKueueConfigName}) {
		t.Error("MultiKueueConfig still exists, want it gone with its last cluster")
	}

	// The fake client drops an object once its last finalizer goes.
	if !gone(t, c, &clusterv1.ManagedCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("ManagedCluster still exists, the finalizer was not released")
	}
}

// A local cluster carrying the finalizer is released without a teardown: it
// was never bootstrapped, and running one would target the hub itself.
func TestFinalizeSkipsTeardownForLocalCluster(t *testing.T) {
	ctx := context.Background()

	cluster := newManagedCluster("local-cluster")
	cluster.Labels = map[string]string{"local-cluster": "true"}
	cluster.Finalizers = []string{multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	hubKueue := &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "local-cluster"},
	}
	c := newFakeClient(t, cluster, hubKueue)
	r := &MultiKueueReconciler{Client: c}

	if err := r.finalizeManagedCluster(ctx, cluster, true); err != nil {
		t.Fatalf("finalizeManagedCluster() error = %v", err)
	}

	if gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "local-cluster"}) {
		t.Error("hub resources were cleaned up for a local cluster, want them untouched")
	}
	if !gone(t, c, &clusterv1.ManagedCluster{}, types.NamespacedName{Name: "local-cluster"}) {
		t.Error("ManagedCluster still exists, the finalizer was not released")
	}
}

// A ManagedCluster being deleted without the addon's finalizer is none of its
// business.
func TestFinalizeIgnoresClusterWithoutFinalizer(t *testing.T) {
	ctx := context.Background()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{"someone.else/cleanup"}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	mkc := &kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}}
	c := newFakeClient(t, cluster, mkc)
	r := &MultiKueueReconciler{Client: c}

	if err := r.finalizeManagedCluster(ctx, cluster, false); err != nil {
		t.Fatalf("finalizeManagedCluster() error = %v", err)
	}
	if gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("hub resources were cleaned up without the addon's finalizer present")
	}
}

// While a ManagedCluster is deleting, other controllers are dropping their own
// finalizers, so the copy the teardown ran against goes out of date. Releasing
// the addon's finalizer must not write that stale list back: the API server
// reads finalizers it has already removed as new ones and rejects the whole
// patch with
//
//	metadata.finalizers: Forbidden: no new finalizers can be added if the
//	object is being deleted
//
// which leaves the cluster stuck in Terminating.
func TestFinalizeDoesNotWriteBackAStaleFinalizerList(t *testing.T) {
	ctx := context.Background()

	const foreign = "managedclusterinfo.finalizers.open-cluster-management.io"

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{foreign, multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	c := newFakeClient(t, cluster, &kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster1"},
	})
	r := &MultiKueueReconciler{Client: c}

	// Another controller finishes its own cleanup while the teardown is in
	// flight, so cluster is now behind the API server.
	current := &clusterv1.ManagedCluster{}
	if err := c.Get(ctx, types.NamespacedName{Name: "cluster1"}, current); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	controllerutil.RemoveFinalizer(current, foreign)
	if err := c.Update(ctx, current); err != nil {
		t.Fatalf("removing the foreign finalizer: %v", err)
	}

	if err := r.finalizeManagedCluster(ctx, cluster, false); err != nil {
		t.Fatalf("finalizeManagedCluster() error = %v", err)
	}

	// With the last finalizer released the fake client drops the object. A
	// surviving ManagedCluster means the foreign finalizer was put back.
	got := &clusterv1.ManagedCluster{}
	if !gone(t, c, got, types.NamespacedName{Name: "cluster1"}) {
		t.Errorf("finalizers = %v, want the ManagedCluster released", got.Finalizers)
	}
}

// A finalizer edit built from a copy the API server has moved past has to be
// refused rather than applied over whatever is there now.
func TestEnsureFinalizerRejectsAStaleCopy(t *testing.T) {
	ctx := context.Background()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	c := newFakeClient(t, cluster)
	r := &MultiKueueReconciler{Client: c}

	stale := cluster.DeepCopy()

	current := &clusterv1.ManagedCluster{}
	if err := c.Get(ctx, types.NamespacedName{Name: "cluster1"}, current); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	current.Labels = map[string]string{"moved": "on"}
	if err := c.Update(ctx, current); err != nil {
		t.Fatalf("updating the ManagedCluster: %v", err)
	}

	err := r.ensureFinalizer(ctx, stale)
	if !apierrors.IsConflict(err) {
		t.Fatalf("ensureFinalizer() error = %v, want a conflict", err)
	}

	// A conflict is ordinary traffic: the reconcile comes back rather than
	// reporting a failure.
	res, err := requeueOnConflict(err)
	if err != nil {
		t.Errorf("requeueOnConflict() error = %v, want the conflict swallowed", err)
	}
	if res.RequeueAfter == 0 {
		t.Errorf("requeueOnConflict() result = %+v, want a requeue", res)
	}
}

// Reconcile must route a deleting cluster to the teardown rather than
// bootstrapping it again.
func TestReconcileFinalizesDeletingCluster(t *testing.T) {
	ctx := context.Background()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	c := newFakeClient(t,
		cluster,
		&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}},
	)
	r := &MultiKueueReconciler{Client: c}

	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "cluster1"}})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if !res.IsZero() {
		t.Errorf("Reconcile() result = %+v, want no requeue after finalizing", res)
	}

	if !gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("MultiKueueCluster still exists, the teardown did not run")
	}
	// No ManagedServiceAccount should have been created on the way out.
	if !gone(t, c, &msav1beta1.ManagedServiceAccount{}, types.NamespacedName{Namespace: "cluster1", Name: msaName}) {
		t.Error("a ManagedServiceAccount was created for a cluster that is being deleted")
	}
}
