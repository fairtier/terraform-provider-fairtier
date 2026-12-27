// Command zerodiff runs the provider's check against a workspace: import
// everything by name, generate the configuration, plan again, and fail on any
// change. The workspace is only read.
//
//	FAIRTIER_URL=https://... FAIRTIER_TOKEN=ftw_... \
//	  go run ./tools/zerodiff -binary terraform -provider-dir ./bin
//
// Exit status: 0 for an empty plan, 1 for a plan with changes, 2 when the
// check could not run.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/fairtier/terraform-provider-fairtier/internal/provider"
	"github.com/fairtier/terraform-provider-fairtier/internal/zerodiff"
)

func main() {
	binary := flag.String("binary", "terraform", "the terraform or tofu executable")
	providerDir := flag.String("provider-dir", "", "directory holding the built terraform-provider-fairtier binary")
	workDir := flag.String("workdir", "", "empty directory for the configuration and plan (default: a new temporary one)")
	verbose := flag.Bool("verbose", false, "print resource names, not only their kinds (keep it off in public logs)")
	flag.Parse()

	if err := run(*binary, *providerDir, *workDir, *verbose); err != nil {
		fmt.Fprintln(os.Stderr, "zerodiff:", err)
		if errors.Is(err, zerodiff.ErrDiff) {
			os.Exit(1)
		}
		os.Exit(2)
	}
}

func run(binary, providerDir, workDir string, verbose bool) error {
	url, token := os.Getenv(provider.EnvURL), os.Getenv(provider.EnvToken)
	if url == "" || token == "" {
		return fmt.Errorf("set %s and %s", provider.EnvURL, provider.EnvToken)
	}
	if providerDir == "" {
		return errors.New("-provider-dir is required")
	}
	abs, err := filepath.Abs(providerDir)
	if err != nil {
		return err
	}
	if workDir == "" {
		if workDir, err = os.MkdirTemp("", "zerodiff-"); err != nil {
			return err
		}
		defer os.RemoveAll(workDir)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	_, err = zerodiff.Run(ctx, zerodiff.Options{
		Binary: binary, ProviderDir: abs, WorkDir: workDir,
		URL: url, Token: token, Verbose: verbose, Out: os.Stdout,
	})
	return err
}
