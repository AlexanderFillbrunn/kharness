package cli

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
)

// run executes the CLI: config resolution, model wiring, session handling and
// rendering all live in session.go's runSession.
func run(ctx context.Context, cfg *effective, o *options, stdout, stderr io.Writer) int {
	return runSession(ctx, cfg, o, stdout, stderr)
}

// buildModelCatalog merges the vendor defaults with the CLI config's
// model_sources document.
func buildModelCatalog(cliFile *CLIFile) (*catalog.ModelCatalog, error) {
	base, err := catalog.NewDefaultModelCatalog(catalog.DefaultAPIs(), nil)
	if err != nil {
		return nil, err
	}
	if cliFile == nil || cliFile.ModelSourcesRaw.Kind == 0 {
		return base, nil
	}
	data, err := yamlMarshalNode(&cliFile.ModelSourcesRaw)
	if err != nil {
		return nil, fmt.Errorf("encode model_sources: %w", err)
	}
	extra, err := catalog.ParseModelCatalog(data)
	if err != nil {
		return nil, fmt.Errorf("parse model_sources: %w", err)
	}
	models := map[string]agent.Model{}
	for k, v := range base.Models {
		models[k] = v
	}
	for k, v := range extra.Models {
		models[k] = v
	}
	merged, err := catalog.NewModelCatalog(catalog.MergeAPIs(base.APIs, extra.APIs), models)
	if err != nil {
		return nil, err
	}
	if extra.DefaultContextWindow > 0 {
		merged.DefaultContextWindow = extra.DefaultContextWindow
	}
	return merged, nil
}

// checkModelRef refuses a ref whose api the catalog does not know — an
// unknown API name is a hard error, never a fallback.
func checkModelRef(mc *catalog.ModelCatalog, ref string) error {
	api, _, _ := strings.Cut(ref, "/")
	if _, ok := mc.APIs[api]; !ok {
		return fmt.Errorf("unknown api %q in model ref %q", api, ref)
	}
	return nil
}

// readInput reads the input file, or stdin for "-".
func readInput(path string) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(os.Stdin)
	}
	return os.ReadFile(path)
}
