// The ONLY module in this repo that imports client-go — and it is a separate module on purpose.
//
// `go get github.com/ConfigButler/krm-stream/gateway` must stay dependency-free: it is the protocol,
// the stream loop and the wire types, and an adopter should not inherit client-go and its transitive
// world just to read a spec-conformant event. The Kubernetes ADAPTER is opt-in, and it lives here.
//
// That split is not bookkeeping. It is the same rule as `Authorizer` and `ClientFor`: the core knows
// KRM, and everything that knows Kubernetes-the-implementation sits behind a seam.
module github.com/ConfigButler/krm-stream/gateway/kube

go 1.27.1

// The k8s.io/* floor is DELIBERATELY the lowest minor we support (1.37 == v0.37.x), and it stays
// there. It is not a version to keep current.
//
// Go's minimal version selection means this line is a FLOOR, not a pin: a consumer already on
// v0.37.4 keeps v0.37.4, and nothing here drags them backwards. But the reverse is not symmetric —
// if we chased patch releases, every adopter would be forced up to whatever we happened to build
// against last, and an adapter has no business dictating which Kubernetes libraries its host runs.
// So we sit on the floor and let the consumer pick the ceiling.
//
// Raise these only to raise the SUPPORTED MINOR, and say why in the commit. This is about the client
// libraries, not the API server: the server requirement stays 1.35+. Not v0.38 yet: it moves to
// structured-merge-diff/v7, and controller-runtime v0.25, which adopters build on, is still v0.37.
//
// The core requirement is the opposite: it is always the release this adapter ships with, and
// Release Please rewrites it in every release PR (the marker below). Never edit it by hand, and never
// pin a pseudo-version: go.work wires the two modules together in this checkout, and CI builds an
// unreleased adapter with the core from the same commit. The adapter relies on core behaviour, not
// only API, so it must never resolve an older core than the one it was released with.
require (
	github.com/ConfigButler/krm-stream/gateway v0.11.0 // x-release-please-version
	k8s.io/api v0.37.0
	k8s.io/apimachinery v0.37.0
	k8s.io/client-go v0.37.0
	k8s.io/utils v0.0.0-20261209134722-0fdc4ec4e9cd
)

require (
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc // indirect
	github.com/emicklei/go-restful/v3 v3.14.0 // indirect
	github.com/fxamacker/cbor/v2 v2.10.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-openapi/core/json v0.0.5 // indirect
	github.com/go-openapi/go-yaml v0.0.6 // indirect
	github.com/go-openapi/jsonpointer v1.0.4 // indirect
	github.com/go-openapi/jsonreference v1.0.4 // indirect
	github.com/go-openapi/swag v0.31.0 // indirect
	github.com/go-openapi/swag/cmdutils v0.31.0 // indirect
	github.com/go-openapi/swag/conv v0.31.0 // indirect
	github.com/go-openapi/swag/fileutils v0.31.0 // indirect
	github.com/go-openapi/swag/jsonutils v0.31.0 // indirect
	github.com/go-openapi/swag/loading v0.31.0 // indirect
	github.com/go-openapi/swag/mangling v0.31.0 // indirect
	github.com/go-openapi/swag/netutils v0.31.0 // indirect
	github.com/go-openapi/swag/pools v0.31.0 // indirect
	github.com/go-openapi/swag/stringutils v0.31.0 // indirect
	github.com/go-openapi/swag/typeutils v0.31.0 // indirect
	github.com/go-openapi/swag/yamlutils v0.31.0 // indirect
	github.com/google/gnostic-models v0.7.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.3-0.20250322232337-35a7c28c31ee // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/spf13/pflag v1.1.0 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	github.com/x448/float16 v0.8.4 // indirect
	go.yaml.in/yaml/v2 v2.4.5 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/oauth2 v0.38.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/term v0.49.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/evanphx/json-patch.v4 v4.13.0 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
	k8s.io/klog/v2 v2.140.0 // indirect
	k8s.io/kube-openapi v0.0.0-20260721132016-d427ff9ee9ad // indirect
	sigs.k8s.io/json v0.0.0-20260909141634-11ed52e25bc5 // indirect
	sigs.k8s.io/randfill v1.0.0 // indirect
	sigs.k8s.io/structured-merge-diff/v6 v6.4.2 // indirect
	sigs.k8s.io/yaml v1.6.0 // indirect
)
