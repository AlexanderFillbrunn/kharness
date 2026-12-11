package agent

import (
	"crypto/sha256"
	"encoding/hex"
)

const (
	anthropicVersion          = "2023-06-01"
	anthropicDefaultMaxTokens = 8192
)

// anthropicCallID derives an identifier for a tool call the projection
// synthesized, which never had a provider ID.
func anthropicCallID(logID string) string {
	sum := sha256.Sum256([]byte(logID))
	return "toolu_" + hex.EncodeToString(sum[:])[:24]
}
