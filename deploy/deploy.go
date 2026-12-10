// Package deploy holds the Kubernetes manifests for self-service, embedded so
// `planestep manifests` can print them.
package deploy

import _ "embed"

//go:embed crd.yaml
var CRD string

//go:embed rbac.yaml
var RBAC string
