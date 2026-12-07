package common

import (
	"fmt"
	"os"
)

const (
	// ClusterProxyURLEnv is the environment variable for cluster proxy URL
	ClusterProxyURLEnv = "CLUSTER_PROXY_URL"
	// KueueNamespaceEnv is the environment variable for kueue installed namespace
	KueueNamespaceEnv = "KUEUE_NAMESPACE"
	// ClusterProxyImpersonationEnv is the environment variable for enabling cluster proxy impersonation
	ClusterProxyImpersonationEnv = "CLUSTER_PROXY_IMPERSONATION_ENABLED"
	// EnableClusterProfileEnv is the environment variable for enabling ClusterProfile mode
	EnableClusterProfileEnv = "ENABLE_CLUSTERPROFILE"

	// PipelinesOperatorCatalogEnv is the environment variable for the OLM
	// CatalogSource the OpenShift Pipelines Operator is subscribed from
	PipelinesOperatorCatalogEnv = "PIPELINES_OPERATOR_CATALOG"
	// PipelinesOperatorChannelEnv is the environment variable for the OLM
	// channel the OpenShift Pipelines Operator is subscribed to
	PipelinesOperatorChannelEnv = "PIPELINES_OPERATOR_CHANNEL"
	// KueueOperatorChannelEnv is the environment variable for the OLM channel
	// the Kueue Operator is subscribed to
	KueueOperatorChannelEnv = "KUEUE_OPERATOR_CHANNEL"
	// CertManagerOperatorChannelEnv is the environment variable for the OLM
	// channel the cert-manager Operator is subscribed to
	CertManagerOperatorChannelEnv = "CERT_MANAGER_OPERATOR_CHANNEL"

	// InstallPipelinesOnHubEnv is the environment variable that opts a hub
	// cluster into having the OpenShift Pipelines Operator installed when
	// nothing on the cluster is subscribed to it yet
	InstallPipelinesOnHubEnv = "INSTALL_PIPELINES_ON_HUB"

	// PipelinesOperatorNamespaceEnv is the environment variable for the
	// namespace the OpenShift Pipelines Operator is subscribed in
	PipelinesOperatorNamespaceEnv = "PIPELINES_OPERATOR_NAMESPACE"
	// CertManagerOperatorNamespaceEnv is the environment variable for the
	// namespace the cert-manager Operator is subscribed in
	CertManagerOperatorNamespaceEnv = "CERT_MANAGER_OPERATOR_NAMESPACE"

	// DefaultOperatorCatalog is the OLM CatalogSource every operator is
	// subscribed from unless something says otherwise. It is the catalog
	// shipping the released builds of all three.
	DefaultOperatorCatalog = "redhat-operators"

	// OLM package names of the operators the addon installs. These name
	// catalog content, not anything the addon owns, so they are fixed rather
	// than configurable.
	PipelinesOperatorPackage   = "openshift-pipelines-operator-rh"
	KueueOperatorPackage       = "kueue-operator"
	CertManagerOperatorPackage = "openshift-cert-manager-operator"

	// Channels each operator is subscribed to when the matching environment
	// variable is unset.
	//
	// pipelines-1.25 is a floor, not just a current version: the plugin is only
	// supported from that channel onwards, so pointing
	// PIPELINES_OPERATOR_CHANNEL at an earlier one is not a configuration the
	// addon is expected to work in.

	DefaultPipelinesOperatorChannel   = "pipelines-1.25"
	DefaultKueueOperatorChannel       = "stable-v1.5"
	DefaultCertManagerOperatorChannel = "stable-v1"

	// Namespaces each operator is subscribed in when the matching environment
	// variable is unset.

	DefaultKueueOperatorNamespace       = "openshift-kueue-operator"
	DefaultPipelinesOperatorNamespace   = "openshift-operators"
	DefaultCertManagerOperatorNamespace = "cert-manager-operator"

	// MultiKueueResourceName is the name used for MultiKueue-related secrets
	MultiKueueResourceName = "multikueue"

	// AdmissionCheckControllerName is the name of the admission check controller
	AdmissionCheckControllerName = "open-cluster-management.io/placement"
)

// The operator getters below read the environment on every call rather than
// caching it, so a catalog, channel or namespace changed on the controller
// Deployment takes effect on the next reconcile.

// GetPipelinesOperatorChannel returns the OLM channel the OpenShift Pipelines
// Operator is subscribed to.
func GetPipelinesOperatorChannel() string {
	return GetEnvOrDefault(PipelinesOperatorChannelEnv, DefaultPipelinesOperatorChannel)
}

// GetPipelinesOperatorCatalog returns the OLM CatalogSource the OpenShift
// Pipelines Operator is subscribed from. Kueue and cert-manager always come
// from DefaultOperatorCatalog; only Pipelines can be pointed at a catalog of
// its own, which is how a cluster is put on a build that the released catalog
// does not carry.
func GetPipelinesOperatorCatalog() string {
	return GetEnvOrDefault(PipelinesOperatorCatalogEnv, DefaultOperatorCatalog)
}

// GetKueueOperatorChannel returns the OLM channel the Kueue Operator is
// subscribed to.
func GetKueueOperatorChannel() string {
	return GetEnvOrDefault(KueueOperatorChannelEnv, DefaultKueueOperatorChannel)
}

// GetCertManagerOperatorChannel returns the OLM channel the cert-manager
// Operator is subscribed to.
func GetCertManagerOperatorChannel() string {
	return GetEnvOrDefault(CertManagerOperatorChannelEnv, DefaultCertManagerOperatorChannel)
}

// GetPipelinesOperatorNamespace returns the namespace the OpenShift Pipelines
// Operator is subscribed in.
func GetPipelinesOperatorNamespace() string {
	return GetEnvOrDefault(PipelinesOperatorNamespaceEnv, DefaultPipelinesOperatorNamespace)
}

// GetKueueOperatorNamespace returns the namespace Kueue components are
// deployed into.
func GetKueueOperatorNamespace() string {
	return GetEnvOrDefault(KueueNamespaceEnv, DefaultKueueOperatorNamespace)
}

// GetCertManagerOperatorNamespace returns the namespace the cert-manager
// Operator is subscribed in.
func GetCertManagerOperatorNamespace() string {
	return GetEnvOrDefault(CertManagerOperatorNamespaceEnv, DefaultCertManagerOperatorNamespace)
}

// GetEnvOrDefault returns the value of envName, falling back to defaultValue
// when the variable is unset or empty.
func GetEnvOrDefault(envName, defaultValue string) string {
	if value := os.Getenv(envName); value != "" {
		return value
	}
	return defaultValue
}

// Get MultiKueue Kubeconfig Secret name
func GetMultiKueueSecretName(clusterName string) string {
	return fmt.Sprintf("%s-%s", MultiKueueResourceName, clusterName)
}

func IsImpersonationMode() bool {
	return os.Getenv(ClusterProxyImpersonationEnv) == "true"
}

// IsClusterProfileEnabled returns true if ClusterProfile mode is enabled
func IsClusterProfileEnabled() bool {
	return os.Getenv(EnableClusterProfileEnv) == "true"
}

// IsPipelinesOnHubEnabled reports whether a hub cluster should have the
// OpenShift Pipelines Operator installed when the package is not subscribed to
// already. It is off unless explicitly switched on, so a hub is never
// subscribed to the operator by surprise.
func IsPipelinesOnHubEnabled() bool {
	return os.Getenv(InstallPipelinesOnHubEnv) == "true"
}
