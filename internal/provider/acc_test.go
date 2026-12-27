package provider_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-testing/helper/acctest"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/knownvalue"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/statecheck"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
	"github.com/hashicorp/terraform-plugin-testing/tfjsonpath"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"

	"github.com/fairtier/terraform-provider-fairtier/internal/provider"
)

// accPrefix starts the name of everything an acceptance test creates, so a
// run that died half way is easy to find and clean up in the workspace.
const accPrefix = "tfacc-"

func accPreCheck(t *testing.T) {
	t.Helper()
	if os.Getenv(provider.EnvURL) == "" || os.Getenv(provider.EnvToken) == "" {
		t.Fatalf("acceptance tests need %s and %s (a workspace:manage token)", provider.EnvURL, provider.EnvToken)
	}
}

// TestAccPipelineLifecycle runs against a real workspace-api (TF_ACC=1):
// create a throwaway, disabled pipeline and a workflow that runs it, change
// both in place, plan again to nothing, import both by name, and destroy
// them. Nothing it creates ever runs: both stay disabled and the pipeline
// has no schedule while enabled. Destroying the pipeline archives it, as a
// delete does; purging an archived pipeline is a person's act (tokens may
// not), so archived tfacc- pipelines accumulate until someone purges them.
func TestAccPipelineLifecycle(t *testing.T) {
	suffix := acctest.RandStringFromCharSet(8, "abcdefghijklmnopqrstuvwxyz0123456789")
	name := accPrefix + suffix
	dataset := "tfacc_" + suffix
	cfg := func(display, path, schedule string) string {
		return fmt.Sprintf(`
provider "fairtier" {}

resource "fairtier_pipeline" "p" {
  name          = %[1]q
  display_name  = %[2]q
  source_type   = "rest_api"
  source_config = jsonencode({
    client    = { base_url = "https://api.example.com/v1/" }
    resources = [%[3]q]
  })
  dataset_name  = %[4]q
  schedule      = %[5]q
  enabled       = false
}

resource "fairtier_workflow" "w" {
  name        = %[1]q
  description = "Created by the provider's acceptance test; safe to delete."
  enabled     = false
  steps       = [{ kind = "pipeline", target = fairtier_pipeline.p.name }]
}
`, name, display, path, dataset, schedule)
	}
	var uid string
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: factories(),
		CheckDestroy: func(*terraform.State) error {
			c := provider.NewClient(os.Getenv(provider.EnvURL), os.Getenv(provider.EnvToken), "tfacc", nil)
			out, err := c.Pipelines.GetPipeline(context.Background(),
				connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: uid}))
			if connect.CodeOf(err) == connect.CodeNotFound {
				return nil
			}
			if err != nil {
				return err
			}
			if out.Msg.GetPipeline().GetArchivedAt() == "" {
				return fmt.Errorf("pipeline %s is still live after destroy", name)
			}
			return nil
		},
		Steps: []resource.TestStep{
			{
				Config: cfg("tfacc "+suffix, "orders", ""),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue("fairtier_pipeline.p", tfjsonpath.New("enabled"), knownvalue.Bool(false)),
					statecheck.ExpectKnownValue("fairtier_pipeline.p", tfjsonpath.New("dlt_name"), knownvalue.NotNull()),
				},
				Check: func(s *terraform.State) error {
					uid = s.RootModule().Resources["fairtier_pipeline.p"].Primary.Attributes["uid"]
					return nil
				},
			},
			{
				Config: cfg("tfacc "+suffix+" (changed)", "customers", "0 3 * * *"),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{
						plancheck.ExpectResourceAction("fairtier_pipeline.p", plancheck.ResourceActionUpdate),
					},
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
				Check: func(s *terraform.State) error {
					// In place: the same pipeline, not a new one.
					if got := s.RootModule().Resources["fairtier_pipeline.p"].Primary.Attributes["uid"]; got != uid {
						return fmt.Errorf("uid changed from %s to %s: the update replaced the pipeline", uid, got)
					}
					return nil
				},
			},
			{ResourceName: "fairtier_pipeline.p", ImportState: true, ImportStateId: name, ImportStateVerify: true},
			{ResourceName: "fairtier_workflow.w", ImportState: true, ImportStateId: name, ImportStateVerify: true},
		},
	})
}
