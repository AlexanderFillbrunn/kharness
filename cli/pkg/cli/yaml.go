package cli

import (
	"encoding/json"

	"gopkg.in/yaml.v3"
)

// yamlMarshalNode re-encodes a parsed YAML node as JSON, which is what
// catalog.ParseModelCatalog reads (YAML is a JSON superset, so any YAML
// document decodes this way).
func yamlMarshalNode(n *yaml.Node) ([]byte, error) {
	var raw any
	if err := n.Decode(&raw); err != nil {
		return nil, err
	}
	return json.Marshal(raw)
}
