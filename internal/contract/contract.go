// The operator<->agent wire contract: the desired payload the operator
// publishes per role and the ack the agent posts on its own Pod. Both
// binaries import only this package to speak to each other.
package contract

// Desired is one role's complete desired state, JSON-encoded into the role
// ConfigMap. Backend hosts are an ordered list; the agent joins them.
type Desired struct {
	ContractVersion   int      `json:"contractVersion"`
	DesiredGeneration int64    `json:"desiredGeneration"`
	Role              string   `json:"role"`
	BackendHosts      []string `json:"backendHosts"`
	BackendPort       int32    `json:"backendPort"`
	ApplyMode         string   `json:"applyMode"`
	// TODO: ini payload, drain/timeout/kill settings.
}

// Ack is the agent's applied-state report, JSON-encoded on its Pod
// annotation. A missing version on the wire reads as version 1.
type Ack struct {
	SupportedContractVersion int      `json:"supportedContractVersion,omitempty"`
	AppliedGeneration        int64    `json:"appliedGeneration,omitempty"`
	CurrentBackendHosts      []string `json:"currentBackendHosts,omitempty"`
	State                    string   `json:"state,omitempty"`
	LastError                string   `json:"lastError,omitempty"`
}
