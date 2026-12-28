package reconcilers

import (
	"context"
	"testing"
	"time"

	"github.com/openshift-pipelines/pipelines-multikueue-plugin/internal/common"
	kueuev1 "github.com/openshift/kueue-operator/pkg/apis/kueueoperator/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "open-cluster-management.io/api/cluster/v1"
	workv1 "open-cluster-management.io/api/work/v1"
	msav1beta1 "open-cluster-management.io/managed-serviceaccount/apis/authentication/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
// that would later have the addon delete records in its name.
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
			cfg := addonOwned(&kueuev1beta2.MultiKueueConfig{
				ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
				Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: tc.start},
			})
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
		addonOwned(&kueuev1beta2.MultiKueueConfig{
			ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
			Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"cluster1", "cluster2"}},
		}),
		addonOwned(&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}}),
		addonOwned(newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("x")})),
		addonOwned(&workv1.ManifestWork{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: manifestWorkName},
		}),
		addonOwned(&msav1beta1.ManagedServiceAccount{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: msaName},
		}),
		// A second cluster's records must survive.
		addonOwned(&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster2"}}),
		addonOwned(newSecret(kueueNS, "cluster2", map[string][]byte{"kubeconfig": []byte("y")})),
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
	c := newFakeClient(t, addonOwned(&kueuev1beta2.MultiKueueCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster1"},
	}))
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
// A spoke that answers nothing must not hold a reconcile open, so every
// bootstrap call to it carries a deadline of its own.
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

// Finalizing clears every hub record the cluster owned and then releases the
// finalizer. Nothing here depends on the spoke being reachable — it is not
// contacted at all — and the release has to happen either way, otherwise the
// ManagedCluster is stuck in Terminating for good.
func TestFinalizeCleansTheHubAndReleases(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	c := newFakeClient(t,
		cluster,
		addonOwned(&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}}),
		addonOwned(&kueuev1beta2.MultiKueueConfig{
			ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
			Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"cluster1"}},
		}),
		addonOwned(newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("x")})),
	)
	r := &MultiKueueReconciler{Client: c}

	if err := r.finalizeManagedCluster(ctx, cluster); err != nil {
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

// A local cluster is skipped wholesale, deletion included — but one that is
// relabelled after being bootstrapped still carries the finalizer, and
// skipping it outright would leave the object in Terminating for good. The
// finalizer is released without deleting any hub record.
func TestReconcileReleasesALocalClusterWithoutCleaningUp(t *testing.T) {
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

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "local-cluster"}}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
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

	if err := r.finalizeManagedCluster(ctx, cluster); err != nil {
		t.Fatalf("finalizeManagedCluster() error = %v", err)
	}
	if gone(t, c, &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}) {
		t.Error("hub resources were cleaned up without the addon's finalizer present")
	}
}

// While a ManagedCluster is deleting, other controllers are dropping their own
// finalizers, so the copy the cleanup ran against goes out of date. Releasing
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

	// Another controller finishes its own cleanup while this one is in
	// flight, so cluster is now behind the API server.
	current := &clusterv1.ManagedCluster{}
	if err := c.Get(ctx, types.NamespacedName{Name: "cluster1"}, current); err != nil {
		t.Fatalf("ManagedCluster was not readable: %v", err)
	}
	controllerutil.RemoveFinalizer(current, foreign)
	if err := c.Update(ctx, current); err != nil {
		t.Fatalf("removing the foreign finalizer: %v", err)
	}

	if err := r.finalizeManagedCluster(ctx, cluster); err != nil {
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

// Reconcile must route a deleting cluster to the cleanup rather than
// bootstrapping it again.
func TestReconcileFinalizesDeletingCluster(t *testing.T) {
	ctx := context.Background()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	cluster.Finalizers = []string{multiKueueFinalizer}
	cluster.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	c := newFakeClient(t,
		cluster,
		addonOwned(&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}}),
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
		t.Error("MultiKueueCluster still exists, the cleanup did not run")
	}
	// No ManagedServiceAccount should have been created on the way out.
	if !gone(t, c, &msav1beta1.ManagedServiceAccount{}, types.NamespacedName{Namespace: "cluster1", Name: msaName}) {
		t.Error("a ManagedServiceAccount was created for a cluster that is being deleted")
	}
}

// The MultiKueueConfig is shared: a cluster registered while this cleanup is
// in flight appends itself to the same object. Deleting a config that looked
// empty in a cache-backed read would take that cluster's routing with it, so
// the delete has to name the exact object that was read.
func TestRemoveFromMultiKueueConfigWillNotDeleteANewerConfig(t *testing.T) {
	ctx := context.Background()

	cfg := addonOwned(&kueuev1beta2.MultiKueueConfig{
		ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
		Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"cluster1"}},
	})
	c := newFakeClient(t, cfg)
	r := &MultiKueueReconciler{Client: c}

	// Another reconcile registers a live cluster after the copy above was
	// read, so cluster1 is no longer the only entry on the server.
	current := &kueuev1beta2.MultiKueueConfig{}
	if err := c.Get(ctx, types.NamespacedName{Name: MultiKueueConfigName}, current); err != nil {
		t.Fatalf("MultiKueueConfig was not readable: %v", err)
	}
	current.Spec.Clusters = []string{"cluster1", "cluster2"}
	if err := c.Update(ctx, current); err != nil {
		t.Fatalf("registering cluster2: %v", err)
	}

	// Serve the stale copy to the cleanup, as a lagging cache would.
	r.Client = staleReader{Client: c, obj: cfg}

	err := r.removeFromMultiKueueConfig(ctx, "cluster1")
	if !apierrors.IsConflict(err) {
		t.Fatalf("removeFromMultiKueueConfig() error = %v, want a conflict", err)
	}

	got := &kueuev1beta2.MultiKueueConfig{}
	if err := c.Get(ctx, types.NamespacedName{Name: MultiKueueConfigName}, got); err != nil {
		t.Fatalf("MultiKueueConfig was deleted, taking cluster2's routing with it: %v", err)
	}
	if len(got.Spec.Clusters) != 2 {
		t.Errorf("clusters = %v, want both still registered", got.Spec.Clusters)
	}
}

// staleReader answers Get for one object from a copy taken earlier, the way a
// watch-backed cache that has not caught up does. Every other call goes
// straight to the wrapped client.
type staleReader struct {
	client.Client
	obj *kueuev1beta2.MultiKueueConfig
}

func (s staleReader) Get(ctx context.Context, key client.ObjectKey, out client.Object, opts ...client.GetOption) error {
	if cfg, ok := out.(*kueuev1beta2.MultiKueueConfig); ok && key.Name == s.obj.Name {
		s.obj.DeepCopyInto(cfg)
		return nil
	}
	return s.Client.Get(ctx, key, out, opts...)
}

// Every hub record is addressed by a name derived from the cluster, not by
// anything that proves the addon created it, and those names are ones a hub
// can already be using — ensureMSA adopts a ManagedServiceAccount that is
// already called pipelines-multikueue rather than creating its own. Detaching
// a cluster must not delete what the addon never made.
func TestCleanupHubLeavesRecordsItDidNotCreate(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	// None of these carry the ownership label: they were on the hub first.
	objs := []client.Object{
		&kueuev1beta2.MultiKueueCluster{ObjectMeta: metav1.ObjectMeta{Name: "cluster1"}},
		newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("x")}),
		&workv1.ManifestWork{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: manifestWorkName},
		},
		&msav1beta1.ManagedServiceAccount{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: msaName},
		},
	}

	c := newFakeClient(t, objs...)
	r := &MultiKueueReconciler{Client: c}

	if err := r.cleanupHub(ctx, "cluster1"); err != nil {
		t.Fatalf("cleanupHub() error = %v", err)
	}

	for _, obj := range objs {
		key := client.ObjectKeyFromObject(obj)
		if gone(t, c, obj.DeepCopyObject().(client.Object), key) {
			t.Errorf("%T %s was deleted, want a resource the addon did not create left alone",
				obj, key)
		}
	}
}

// A MultiKueueConfig the hub already had is shared with whoever made it. Its
// last cluster leaving is not licence to delete it — spec.clusters cannot be
// emptied either, so the entry stays and an administrator can remove it.
func TestRemoveFromMultiKueueConfigKeepsAConfigItDidNotCreate(t *testing.T) {
	ctx := context.Background()

	c := newFakeClient(t, &kueuev1beta2.MultiKueueConfig{
		ObjectMeta: metav1.ObjectMeta{Name: MultiKueueConfigName},
		Spec:       kueuev1beta2.MultiKueueConfigSpec{Clusters: []string{"cluster1"}},
	})
	r := &MultiKueueReconciler{Client: c}

	if err := r.removeFromMultiKueueConfig(ctx, "cluster1"); err != nil {
		t.Fatalf("removeFromMultiKueueConfig() error = %v", err)
	}

	got := &kueuev1beta2.MultiKueueConfig{}
	if err := c.Get(ctx, types.NamespacedName{Name: MultiKueueConfigName}, got); err != nil {
		t.Fatalf("MultiKueueConfig was deleted, want one the addon did not create left alone: %v", err)
	}
}

// What the bootstrap creates has to be stamped, or the cleanup above will
// skip all of it. Adoption is the other half: a record that was already there
// keeps whatever labels it had.
func TestBootstrapStampsWhatItCreates(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	cluster := newManagedCluster("cluster1", "https://api.cluster1.example.com:6443")
	msaSecret := newSecret("cluster1", "token", map[string][]byte{
		"token":  []byte("tok"),
		"ca.crt": []byte("ca"),
	})

	c := newFakeClient(t, cluster)
	r := &MultiKueueReconciler{Client: c}

	if err := r.ensureMSA(ctx, "cluster1"); err != nil {
		t.Fatalf("ensureMSA() error = %v", err)
	}
	if _, err := r.ensureKubeConfigSecret(ctx, cluster, msaSecret); err != nil {
		t.Fatalf("ensureKubeConfigSecret() error = %v", err)
	}
	if err := r.ensureBootstrapManifestWork(ctx, "cluster1"); err != nil {
		t.Fatalf("ensureBootstrapManifestWork() error = %v", err)
	}
	if err := r.ensureMultiKueueCluster(ctx, "cluster1", &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: kueueNS, Name: "cluster1"},
	}); err != nil {
		t.Fatalf("ensureMultiKueueCluster() error = %v", err)
	}

	for _, tc := range []struct {
		name string
		obj  client.Object
		key  types.NamespacedName
	}{
		{"ManagedServiceAccount", &msav1beta1.ManagedServiceAccount{}, types.NamespacedName{Namespace: "cluster1", Name: msaName}},
		{"kubeconfig Secret", &corev1.Secret{}, types.NamespacedName{Namespace: kueueNS, Name: "cluster1"}},
		{"ManifestWork", &workv1.ManifestWork{}, types.NamespacedName{Namespace: "cluster1", Name: manifestWorkName}},
		{"MultiKueueCluster", &kueuev1beta2.MultiKueueCluster{}, types.NamespacedName{Name: "cluster1"}},
		{"MultiKueueConfig", &kueuev1beta2.MultiKueueConfig{}, types.NamespacedName{Name: MultiKueueConfigName}},
	} {
		if err := c.Get(ctx, tc.key, tc.obj); err != nil {
			t.Errorf("%s was not created: %v", tc.name, err)
			continue
		}
		if !isAddonOwned(tc.obj) {
			t.Errorf("%s carries no ownership label, the cleanup will skip it", tc.name)
		}
	}
}

// An existing ManagedServiceAccount is adopted rather than created, so it must
// not be claimed: ensureMSA leaves one that is already there untouched, and
// the cleanup must then leave it alone too.
func TestEnsureMSADoesNotClaimAnAdoptedAccount(t *testing.T) {
	ctx := context.Background()

	existing := &msav1beta1.ManagedServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Namespace: "cluster1", Name: msaName},
	}
	c := newFakeClient(t, existing)
	r := &MultiKueueReconciler{Client: c}

	if err := r.ensureMSA(ctx, "cluster1"); err != nil {
		t.Fatalf("ensureMSA() error = %v", err)
	}

	got := &msav1beta1.ManagedServiceAccount{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "cluster1", Name: msaName}, got); err != nil {
		t.Fatalf("ManagedServiceAccount was not readable: %v", err)
	}
	if isAddonOwned(got) {
		t.Error("an adopted ManagedServiceAccount was stamped as the addon's")
	}
}

// The ownership check is read live, not from the manager's cache. A cache
// that is a moment behind still shows a Secret the addon created where
// someone has since replaced it with their own, and this read is the one
// thing standing between that Secret and a delete.
func TestCleanupHubReadsOwnershipFromTheAPIServer(t *testing.T) {
	ctx := context.Background()
	kueueNS := common.GetKueueOperatorNamespace()

	// What the API server holds: a Secret that is not the addon's.
	live := newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("theirs")})
	c := newFakeClient(t, live)

	// What a lagging cache still remembers: the addon's own Secret, under the
	// same name.
	cached := addonOwned(newSecret(kueueNS, "cluster1", map[string][]byte{"kubeconfig": []byte("ours")}))

	r := &MultiKueueReconciler{
		Client:    staleSecretReader{Client: c, obj: cached},
		APIReader: c,
	}

	if err := r.cleanupHub(ctx, "cluster1"); err != nil {
		t.Fatalf("cleanupHub() error = %v", err)
	}

	if gone(t, c, &corev1.Secret{}, types.NamespacedName{Namespace: kueueNS, Name: "cluster1"}) {
		t.Error("a Secret the addon did not create was deleted on the strength of a stale cached read")
	}
}

// staleSecretReader answers Get for one Secret from a copy taken earlier, the
// way a watch-backed cache that has not caught up does.
type staleSecretReader struct {
	client.Client
	obj *corev1.Secret
}

func (s staleSecretReader) Get(ctx context.Context, key client.ObjectKey, out client.Object, opts ...client.GetOption) error {
	if secret, ok := out.(*corev1.Secret); ok && key.Name == s.obj.Name && key.Namespace == s.obj.Namespace {
		s.obj.DeepCopyInto(secret)
		return nil
	}
	return s.Client.Get(ctx, key, out, opts...)
}
