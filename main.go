// Command terraform-provider-fairtier is a Terraform and OpenTofu provider for
// one FairTier workspace. It talks only to the workspace's own API
// (workspace-api), so it works the same for a self-hosted workspace.
package main

import (
	"context"
	"flag"
	"log"

	"github.com/hashicorp/terraform-plugin-framework/providerserver"

	"github.com/fairtier/terraform-provider-fairtier/internal/provider"
)

// version is set by the build (-ldflags "-X main.version=..."); "dev" otherwise.
var version = "dev"

func main() {
	var debug bool
	flag.BoolVar(&debug, "debug", false, "run the provider with support for debuggers such as delve")
	flag.Parse()

	err := providerserver.Serve(context.Background(), provider.New(version), providerserver.ServeOpts{
		// The provider is not published to any registry. This address is what
		// a dev_overrides entry or a filesystem mirror names it by.
		Address: "registry.terraform.io/fairtier/fairtier",
		Debug:   debug,
	})
	if err != nil {
		log.Fatal(err)
	}
}
