package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// hashObject fingerprints any JSON-marshalable value; used for cheap
// changed-or-not comparisons on status and desired state.
func hashObject(value any) string {
	payload, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
