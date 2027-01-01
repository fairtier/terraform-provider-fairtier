package provider_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework/providerserver"
	"github.com/hashicorp/terraform-plugin-go/tfprotov6"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/knownvalue"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/statecheck"
	"github.com/hashicorp/terraform-plugin-testing/tfjsonpath"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"

	"github.com/fairtier/terraform-provider-fairtier/internal/fakeserver"
	"github.com/fairtier/terraform-provider-fairtier/internal/provider"
)

const fakeToken = "ftw_test"

func factories() map[string]func() (tfprotov6.ProviderServer, error) {
	return map[string]func() (tfprotov6.ProviderServer, error){
		"fairtier": providerserver.NewProtocol6WithError(provider.New("test")()),
	}
}

// fake starts a fake workspace and returns it, its client and the provider
// block that points at it.
func fake(t *testing.T) (*fakeserver.Server, *provider.Client, string) {
	t.Helper()
	return fakeOf(t, false)
}

// fakeOf is fake answering as a workspace-api older than 0.85.0 when legacy
// is set (fakeserver.Server.Legacy).
func fakeOf(t *testing.T, legacy bool) (*fakeserver.Server, *provider.Client, string) {
	t.Helper()
	srv := fakeserver.New(fakeToken)
	srv.Legacy = legacy
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	return srv, provider.NewClient(hs.URL, fakeToken, "test", nil),
		fmt.Sprintf("provider \"fairtier\" {\n  url   = %q\n  token = %q\n}\n", hs.URL, fakeToken)
}

// forEachWorkspace runs test against the fake as a current workspace and as
// one older than 0.85.0, whose save answers the provider reads back.
func forEachWorkspace(t *testing.T, test func(t *testing.T, legacy bool)) {
	t.Run("current", func(t *testing.T) { test(t, false) })
	t.Run("before 0.85.0", func(t *testing.T) { test(t, true) })
}

const restConfig = `jsonencode({
    client    = { base_url = "https://api.example.com/v1/" }
    resources = ["orders"]
  })`

func TestPipelineLifecycle(t *testing.T) {
	forEachWorkspace(t, testPipelineLifecycle)
}

func testPipelineLifecycle(t *testing.T, legacy bool) {
	_, _, prov := fakeOf(t, legacy)
	cfg := func(display, schedule string, enabled bool) string {
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "orders" {
  name          = "orders"
  display_name  = %q
  source_type   = "rest_api"
  source_config = %s
  dataset_name  = "shop"
  schedule      = %q
  enabled       = %t
}
`, display, restConfig, schedule, enabled)
	}
	addr := "fairtier_pipeline.orders"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				Config: cfg("Orders", "", false),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("id"), knownvalue.StringExact("orders")),
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("enabled"), knownvalue.Bool(false)),
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("write_disposition"), knownvalue.StringExact("append")),
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("dlt_name"), knownvalue.NotNull()),
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("uid"), knownvalue.NotNull()),
				},
			},
			{
				Config: cfg("Orders (shop)", "0 6 * * *", true),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply:             []plancheck.PlanCheck{plancheck.ExpectResourceAction(addr, plancheck.ResourceActionUpdate)},
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
			},
			{
				ResourceName:      addr,
				ImportState:       true,
				ImportStateId:     "orders",
				ImportStateVerify: true,
			},
		},
	})
}

// A workspace:inspect token is enough for everything that only reads: a
// refresh, a plan and an import. An apply that would write is refused by the
// workspace, and says why.
func TestInspectTokenPlansButCannotApply(t *testing.T) {
	const inspectToken = "ftw_inspect"
	srv, _, manage := fake(t)
	srv.InspectToken = inspectToken
	inspect := strings.Replace(manage, fakeToken, inspectToken, 1)
	res := func(display string) string {
		return fmt.Sprintf(`
resource "fairtier_pipeline" "orders" {
  name          = "orders"
  display_name  = %q
  source_type   = "rest_api"
  source_config = %s
  dataset_name  = "shop"
  enabled       = false
}
`, display, restConfig)
	}
	addr := "fairtier_pipeline.orders"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			// Created with a manage token.
			{Config: manage + res("Orders")},
			// Refreshed and planned with an inspect token: nothing to do.
			{
				Config:   inspect + res("Orders"),
				PlanOnly: true,
			},
			// A change plans as an update, and the apply is refused.
			{
				Config: inspect + res("Orders (shop)"),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{plancheck.ExpectResourceAction(addr, plancheck.ResourceActionUpdate)},
				},
				ExpectError: regexp.MustCompile(`permission_denied: a workspace:inspect`),
			},
			// Imported with an inspect token.
			{
				Config:            inspect + res("Orders"),
				ResourceName:      addr,
				ImportState:       true,
				ImportStateId:     "orders",
				ImportStateVerify: true,
			},
			// The refused apply changed nothing; the test's own destroy
			// then runs with the manage token of this last step.
			{
				Config:   manage + res("Orders"),
				PlanOnly: true,
			},
		},
	})
}

func TestPipelineRenameReplaces(t *testing.T) {
	_, _, prov := fake(t)
	cfg := func(name string) string {
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "p" {
  name          = %q
  source_type   = "rest_api"
  source_config = %s
  dataset_name  = "shop"
}
`, name, restConfig)
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{Config: cfg("orders")},
			{
				Config: cfg("orders-v2"),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{plancheck.ExpectResourceAction("fairtier_pipeline.p", plancheck.ResourceActionReplace)},
				},
			},
		},
	})
}

func TestPipelineSourceTypeReplaces(t *testing.T) {
	_, _, prov := fake(t)
	cfg := func(typ, config string) string {
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "p" {
  name          = "orders"
  source_type   = %q
  source_config = %s
  dataset_name  = "shop"
}
`, typ, config)
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{Config: cfg("rest_api", restConfig)},
			{
				Config: cfg("filesystem", `jsonencode({ bucket_url = "s3://example/data", file_glob = "*.csv" })`),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{plancheck.ExpectResourceAction("fairtier_pipeline.p", plancheck.ResourceActionReplace)},
				},
			},
		},
	})
}

func TestPipelineCredentials(t *testing.T) {
	_, client, prov := fake(t)
	cfg := func(creds string) string {
		line := ""
		if creds != "" {
			line = fmt.Sprintf("source_credentials = %q", creds)
		}
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "p" {
  name          = "orders"
  source_type   = "rest_api"
  source_config = %s
  dataset_name  = "shop"
  %s
}
`, restConfig, line)
	}
	addr := "fairtier_pipeline.p"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				Config: cfg(`{"api_key":"one"}`),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("has_credentials"), knownvalue.Bool(true)),
				},
			},
			{
				// Someone changes the credentials outside Terraform: the
				// fingerprint moves, and the plan applies the configuration's
				// again.
				PreConfig: func() {
					ctx := context.Background()
					got, err := client.Pipelines.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Slug: "orders"}))
					if err != nil {
						t.Fatal(err)
					}
					p := got.Msg.GetPipeline()
					_, err = client.Pipelines.UpdatePipeline(ctx, connect.NewRequest(&pipelinev1.UpdatePipelineRequest{
						Id: p.GetId(), ExpectedVersion: p.GetVersion(), SourceConfig: p.GetSourceConfig(),
						DatasetName: p.GetDatasetName(), WriteDisposition: p.GetWriteDisposition(), Enabled: p.GetEnabled(),
						SourceCredentials: `{"api_key":"changed"}`,
					}))
					if err != nil {
						t.Fatal(err)
					}
				},
				Config: cfg(`{"api_key":"one"}`),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{plancheck.ExpectResourceAction(addr, plancheck.ResourceActionUpdate)},
				},
			},
			{
				// Removed from a configuration that set them: dropped.
				Config: cfg(""),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("has_credentials"), knownvalue.Bool(false)),
				},
			},
		},
	})
}

func TestPipelineConnectionAttachDetach(t *testing.T) {
	srv, _, prov := fake(t)
	srv.AddConnection("sales-google", "Sales Google")
	cfg := func(withConn bool) string {
		conn := ""
		if withConn {
			conn = `connection_name = fairtier_connection.google.name`
		}
		return prov + fmt.Sprintf(`
import {
  to = fairtier_connection.google
  id = "sales-google"
}
resource "fairtier_connection" "google" {
  name         = "sales-google"
  display_name = "Sales Google"
}
resource "fairtier_pipeline" "sheet" {
  name          = "budget"
  source_type   = "google_sheets"
  source_config = jsonencode({ spreadsheet_url_or_id = "1abc", range_names = ["Sheet1"] })
  dataset_name  = "budget"
  %s
}
`, conn)
	}
	addr := "fairtier_pipeline.sheet"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				Config: cfg(true),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("connection_name"), knownvalue.StringExact("sales-google")),
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("has_credentials"), knownvalue.Bool(true)),
				},
			},
			{
				Config: cfg(false),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("connection_name"), knownvalue.Null()),
					statecheck.ExpectKnownValue(addr, tfjsonpath.New("has_credentials"), knownvalue.Bool(false)),
				},
			},
		},
	})
}

func TestTransformationAndWorkflow(t *testing.T) {
	forEachWorkspace(t, testTransformationAndWorkflow)
}

func testTransformationAndWorkflow(t *testing.T, legacy bool) {
	_, _, prov := fakeOf(t, legacy)
	cfg := func(schemas, steps string) string {
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "orders" {
  name          = "orders"
  source_type   = "rest_api"
  source_config = %s
  dataset_name  = "shop"
}
resource "fairtier_transformation" "marts" {
  name                   = "marts"
  schemas                = %s
  trigger_after_pipeline = fairtier_pipeline.orders.name
}
resource "fairtier_workflow" "nightly" {
  name     = "nightly"
  schedule = "0 2 * * *"
  steps    = %s
}
`, restConfig, schemas, steps)
	}
	both := `[
    { kind = "pipeline", target = fairtier_pipeline.orders.name },
    { kind = "transformation", target = fairtier_transformation.marts.name },
  ]`
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				Config: cfg(`["staging", "marts"]`, both),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue("fairtier_transformation.marts", tfjsonpath.New("repo_ref"), knownvalue.StringExact("main")),
					statecheck.ExpectKnownValue("fairtier_transformation.marts", tfjsonpath.New("schemas"),
						knownvalue.ListExact([]knownvalue.Check{knownvalue.StringExact("staging"), knownvalue.StringExact("marts")})),
					statecheck.ExpectKnownValue("fairtier_workflow.nightly", tfjsonpath.New("enabled"), knownvalue.Bool(true)),
				},
			},
			{
				Config: cfg(`["marts"]`, `[{ kind = "transformation", target = fairtier_transformation.marts.name }]`),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{
						plancheck.ExpectResourceAction("fairtier_transformation.marts", plancheck.ResourceActionUpdate),
						plancheck.ExpectResourceAction("fairtier_workflow.nightly", plancheck.ResourceActionUpdate),
					},
				},
			},
			{ResourceName: "fairtier_transformation.marts", ImportState: true, ImportStateId: "marts", ImportStateVerify: true},
			{ResourceName: "fairtier_workflow.nightly", ImportState: true, ImportStateId: "nightly", ImportStateVerify: true},
		},
	})
}

func TestDisabledTransformation(t *testing.T) {
	forEachWorkspace(t, testDisabledTransformation)
}

func testDisabledTransformation(t *testing.T, legacy bool) {
	_, _, prov := fakeOf(t, legacy)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config: prov + `
resource "fairtier_transformation" "t" {
  name    = "paused"
  enabled = false
}
`,
			ConfigStateChecks: []statecheck.StateCheck{
				statecheck.ExpectKnownValue("fairtier_transformation.t", tfjsonpath.New("enabled"), knownvalue.Bool(false)),
			},
		}},
	})
}

func TestSQLDatabaseNeedsBackend(t *testing.T) {
	_, _, prov := fake(t)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config: prov + `
resource "fairtier_pipeline" "db" {
  name          = "crm"
  source_type   = "sql_database"
  source_config = jsonencode({ host = "db.example.com", database = "crm" })
  dataset_name  = "crm"
}
`,
			ExpectError: regexp.MustCompile(`sql_database needs an explicit backend`),
		}},
	})
}

func TestConnectionCreateNeedsGrant(t *testing.T) {
	_, _, prov := fake(t)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config:      prov + `resource "fairtier_connection" "c" { name = "google" }`,
			ExpectError: regexp.MustCompile(`A connection needs an authorization`),
		}},
	})
}

func TestImportRefusesInvalidName(t *testing.T) {
	_, _, prov := fake(t)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config: prov + `resource "fairtier_workflow" "w" {
  name  = "w"
  steps = [{ kind = "pipeline", target = "p" }]
}`,
			ResourceName:  "fairtier_workflow.w",
			ImportState:   true,
			ImportStateId: "Not A Name",
			ExpectError:   regexp.MustCompile(`Invalid import id`),
		}},
	})
}

func TestSQLDatabaseBackendKeptOnUpdate(t *testing.T) {
	_, _, prov := fake(t)
	cfg := func(config string) string {
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "db" {
  name          = "crm"
  source_type   = "sql_database"
  source_config = %s
  dataset_name  = "crm"
}
`, config)
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{Config: cfg(`jsonencode({ host = "db.example.com", database = "crm", backend = "pyarrow" })`)},
			{
				// The workspace would keep the stored backend: refused at plan.
				Config:      cfg(`jsonencode({ host = "db.example.com", database = "crm" })`),
				ExpectError: regexp.MustCompile(`sql_database needs an explicit backend`),
			},
		},
	})
}

func TestTransformationRepoMoveResendsCredentials(t *testing.T) {
	_, _, prov := fake(t)
	cfg := func(url string) string {
		return prov + fmt.Sprintf(`
resource "fairtier_transformation" "t" {
  name            = "external"
  repo_url        = %q
  git_credentials = jsonencode({ username = "ci", token = "secret" })
}
`, url)
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{Config: cfg("https://git.example.com/a/dbt.git")},
			{
				Config: cfg("https://git.example.org/b/dbt.git"),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue("fairtier_transformation.t", tfjsonpath.New("has_git_credentials"), knownvalue.Bool(true)),
				},
			},
		},
	})
}

func TestScheduleWhitespaceRefused(t *testing.T) {
	_, _, prov := fake(t)
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config: prov + `
resource "fairtier_workflow" "w" {
  name     = "w"
  schedule = " 0 2 * * *"
  steps    = [{ kind = "pipeline", target = "p" }]
}
`,
			ExpectError: regexp.MustCompile(`no leading or trailing whitespace`),
		}},
	})
}

func TestSQLDatabaseBackendNullAndReplace(t *testing.T) {
	_, _, prov := fake(t)
	cfg := func(typ, config string) string {
		return prov + fmt.Sprintf(`
resource "fairtier_pipeline" "db" {
  name          = "crm"
  source_type   = %q
  source_config = %s
  dataset_name  = "crm"
}
`, typ, config)
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				// null is absent to the workspace.
				Config:      cfg("sql_database", `jsonencode({ host = "db.example.com", database = "crm", backend = null })`),
				ExpectError: regexp.MustCompile(`sql_database needs an explicit backend`),
			},
			{Config: cfg("rest_api", restConfig)},
			{
				// A replace creates: the workspace would fill the backend in.
				Config:      cfg("sql_database", `jsonencode({ host = "db.example.com", database = "crm" })`),
				ExpectError: regexp.MustCompile(`sql_database needs an explicit backend`),
			},
		},
	})
}

// A display name with whitespace at its start or end, or of whitespace only,
// fails the plan for every kind, before anything is written: the workspace
// refuses it (0.87.0 and later) or stored it otherwise than planned (older).
// Spaces inside it are kept as written.
func TestDisplayNameRefusesSurroundingWhitespace(t *testing.T) {
	_, _, prov := fake(t)
	pipeline := func(display string) string {
		return `
resource "fairtier_pipeline" "p" {
  name          = "p"
  display_name  = ` + display + `
  source_type   = "rest_api"
  source_config = ` + restConfig + `
  dataset_name  = "shop"
}
`
	}
	configs := map[string]func(string) string{
		"pipeline": pipeline,
		"transformation": func(display string) string {
			return `
resource "fairtier_transformation" "t" {
  name         = "t"
  display_name = ` + display + `
}
`
		},
		"workflow": func(display string) string {
			return pipeline(`"P"`) + `
resource "fairtier_workflow" "w" {
  name         = "w"
  display_name = ` + display + `
  steps        = [{ kind = "pipeline", target = fairtier_pipeline.p.name }]
}
`
		},
		"connection": func(display string) string {
			return `
resource "fairtier_connection" "c" {
  name            = "c"
  type            = "google"
  display_name    = ` + display + `
  google_grant_id = "g"
}
`
		},
	}
	for kind, cfg := range configs {
		for _, bad := range []string{`" Nightly"`, `"Nightly "`, `"   "`, `"Nightly\t"`, `""`} {
			t.Run(kind+" "+bad, func(t *testing.T) {
				resource.UnitTest(t, resource.TestCase{
					ProtoV6ProviderFactories: factories(),
					Steps: []resource.TestStep{{
						Config:      prov + cfg(bad),
						ExpectError: regexp.MustCompile(`Invalid display name`),
					}},
				})
			})
		}
	}

	addr := "fairtier_workflow.w"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config: prov + configs["workflow"](`"Nightly  run"`),
			ConfigStateChecks: []statecheck.StateCheck{
				statecheck.ExpectKnownValue(addr, tfjsonpath.New("display_name"), knownvalue.StringExact("Nightly  run")),
			},
			ConfigPlanChecks: resource.ConfigPlanChecks{
				PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
			},
		}},
	})
}
