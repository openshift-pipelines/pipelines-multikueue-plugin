package manifest

import (
	"io/fs"
	"slices"
	"testing"

	"sigs.k8s.io/yaml"
)

// wantManifests lists every file the embedded FS is expected to carry, along
// with the identity the ManifestWork bootstrap relies on.
var wantManifests = []struct {
	file       string
	kind       string
	name       string
	apiVersion string
}{
	{
		file:       "manifests/cluster-role.yaml",
		kind:       "ClusterRole",
		name:       "multikueue",
		apiVersion: "rbac.authorization.k8s.io/v1",
	},
	{
		file:       "manifests/cluster-role-binding.yaml",
		kind:       "ClusterRoleBinding",
		name:       "multikueue",
		apiVersion: "rbac.authorization.k8s.io/v1",
	},
}

func TestManifestFSContents(t *testing.T) {
	for _, tt := range wantManifests {
		t.Run(tt.file, func(t *testing.T) {
			data, err := ManifestFS.ReadFile(tt.file)
			if err != nil {
				t.Fatalf("ReadFile(%q) error = %v", tt.file, err)
			}
			if len(data) == 0 {
				t.Fatalf("%s is empty", tt.file)
			}

			var obj struct {
				APIVersion string `json:"apiVersion"`
				Kind       string `json:"kind"`
				Metadata   struct {
					Name string `json:"name"`
				} `json:"metadata"`
			}
			if err := yaml.Unmarshal(data, &obj); err != nil {
				t.Fatalf("%s is not valid YAML: %v", tt.file, err)
			}

			if obj.APIVersion != tt.apiVersion {
				t.Errorf("apiVersion = %q, want %q", obj.APIVersion, tt.apiVersion)
			}
			if obj.Kind != tt.kind {
				t.Errorf("kind = %q, want %q", obj.Kind, tt.kind)
			}
			if obj.Metadata.Name != tt.name {
				t.Errorf("metadata.name = %q, want %q", obj.Metadata.Name, tt.name)
			}
		})
	}
}

// TestManifestFSHasNoExtraFiles keeps the embed pattern and the bootstrap in
// sync: a new manifest dropped into the directory is embedded automatically but
// is not wired into buildBootstrapManifests, so it should be a deliberate change.
func TestManifestFSHasNoExtraFiles(t *testing.T) {
	entries, err := fs.ReadDir(ManifestFS, "manifests")
	if err != nil {
		t.Fatalf("ReadDir error = %v", err)
	}

	got := make(map[string]bool, len(entries))
	for _, e := range entries {
		got["manifests/"+e.Name()] = true
	}

	for _, tt := range wantManifests {
		if !got[tt.file] {
			t.Errorf("%s is missing from the embedded FS", tt.file)
		}
		delete(got, tt.file)
	}
	for extra := range got {
		t.Errorf("unexpected embedded file %s; wire it into buildBootstrapManifests or update this test", extra)
	}
}

func TestManifestFSMissingFile(t *testing.T) {
	if _, err := ManifestFS.ReadFile("manifests/nope.yaml"); err == nil {
		t.Fatal("ReadFile succeeded for a missing file, want an error")
	}
}

// The spoke ClusterBootstrap reads and patches the singleton TektonConfig to
// enable Kueue. The ClusterRole shipped to the managed cluster has to carry
// that permission or the patch is rejected at runtime.
func TestClusterRoleGrantsTektonConfigAccess(t *testing.T) {
	var found bool
	for _, rule := range clusterRoleRules(t) {
		if !slices.Contains(rule.APIGroups, "operator.tekton.dev") ||
			!slices.Contains(rule.Resources, "tektonconfigs") {
			continue
		}
		found = true
		for _, verb := range []string{"get", "patch"} {
			if !slices.Contains(rule.Verbs, verb) {
				t.Errorf("tektonconfigs rule verbs = %v, missing %q", rule.Verbs, verb)
			}
		}
	}
	if !found {
		t.Error("cluster-role.yaml has no rule for operator.tekton.dev/tektonconfigs")
	}
}

// The syncer service runs on the spoke under the addon's ServiceAccount and
// creates Secrets there. The ClusterRole shipped to the managed cluster has to
// carry that permission or the create is rejected at runtime.
func TestClusterRoleGrantsSecretAccess(t *testing.T) {
	var found bool
	for _, rule := range clusterRoleRules(t) {
		if !slices.Contains(rule.APIGroups, "") ||
			!slices.Contains(rule.Resources, "secrets") {
			continue
		}
		found = true
		for _, verb := range []string{"get", "create"} {
			if !slices.Contains(rule.Verbs, verb) {
				t.Errorf("secrets rule verbs = %v, missing %q", rule.Verbs, verb)
			}
		}
	}
	if !found {
		t.Error("cluster-role.yaml has no rule for core/secrets")
	}
}

// The grant on Secrets is deliberately narrow. This ClusterRole is bound
// cluster-wide on the spoke, so list and watch would let anything holding the
// addon's token enumerate every credential on that cluster, and update would
// let it rewrite them. The syncer only needs to create its own Secrets and
// read them back.
//
// Keeping Secrets in a rule of their own is what makes that possible: the
// namespaces rule alongside it is much broader, and merging the two would
// silently hand all of those verbs to Secrets as well. This test fails if that
// happens.
func TestClusterRoleDoesNotGrantBroadSecretAccess(t *testing.T) {
	forbidden := []string{"list", "watch", "update", "patch", "delete", "deletecollection", "*"}

	for _, rule := range clusterRoleRules(t) {
		if !slices.Contains(rule.APIGroups, "") ||
			!slices.Contains(rule.Resources, "secrets") {
			continue
		}
		for _, verb := range forbidden {
			if slices.Contains(rule.Verbs, verb) {
				t.Errorf("secrets rule verbs = %v, must not include %q on a cluster-wide binding",
					rule.Verbs, verb)
			}
		}
	}
}

// clusterRoleRules parses the spoke ClusterRole's policy rules out of the
// embedded manifest.
func clusterRoleRules(t *testing.T) []struct {
	APIGroups []string `json:"apiGroups"`
	Resources []string `json:"resources"`
	Verbs     []string `json:"verbs"`
} {
	t.Helper()

	data, err := ManifestFS.ReadFile("manifests/cluster-role.yaml")
	if err != nil {
		t.Fatalf("ReadFile error = %v", err)
	}

	var role struct {
		Rules []struct {
			APIGroups []string `json:"apiGroups"`
			Resources []string `json:"resources"`
			Verbs     []string `json:"verbs"`
		} `json:"rules"`
	}
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatalf("cluster-role.yaml is not valid YAML: %v", err)
	}

	return role.Rules
}
