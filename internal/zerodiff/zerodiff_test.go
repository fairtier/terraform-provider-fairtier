package zerodiff_test

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"

	"github.com/fairtier/terraform-provider-fairtier/internal/fakeserver"
	"github.com/fairtier/terraform-provider-fairtier/internal/provider"
	"github.com/fairtier/terraform-provider-fairtier/internal/zerodiff"
)

const (
	token = "ftw_zerodiff"
	// The check reads only, so it runs with a workspace:inspect token: a
	// write it ever made would fail here.
	inspectToken = "ftw_zerodiff_inspect"
)

// buildProvider builds the provider binary into a fresh directory.
func buildProvider(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	name := "terraform-provider-fairtier"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", filepath.Join(dir, name), ".")
	cmd.Dir = filepath.Join("..", "..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building the provider: %v\n%s", err, out)
	}
	return dir
}

// seed fills the fake workspace with one of everything, in the shapes that
// are easy to get wrong: re-encoded JSON, credentials, a connection, a name
// starting with a digit, a trigger, a schema list, a disabled workflow.
func seed(t *testing.T, srv *fakeserver.Server, c *provider.Client) {
	t.Helper()
	ctx := context.Background()
	srv.AddConnection("sales-google", "Sales Google")
	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(c.Pipelines.CreatePipeline(ctx, connect.NewRequest(&pipelinev1.CreatePipelineRequest{
		Slug: "orders", DisplayName: "Orders", SourceType: "rest_api", DatasetName: "shop",
		SourceConfig:      `{"resources":["orders"],"client":{"base_url":"https://api.example.com/","paginator":{"type":"cursor","limit":1.5}}}`,
		SourceCredentials: `{"api_key":"x"}`, Schedule: "0 * * * *",
	})))
	must(c.Pipelines.CreatePipeline(ctx, connect.NewRequest(&pipelinev1.CreatePipelineRequest{
		Slug: "2024-budget", SourceType: "google_sheets", DatasetName: "budget",
		SourceConfig: `{"spreadsheet_url_or_id":"1abc"}`, ConnectionSlug: "sales-google",
	})))
	must(c.Pipelines.CreatePipeline(ctx, connect.NewRequest(&pipelinev1.CreatePipelineRequest{
		Slug: "crm", SourceType: "sql_database", DatasetName: "crm", WriteDisposition: "merge", MergeStrategy: "upsert",
		SourceConfig: `{"host":"db.example.com","database":"crm"}`,
	})))
	must(c.Transformations.CreateTransformation(ctx, connect.NewRequest(&transformationv1.CreateTransformationRequest{
		Slug: "marts", Schemas: []string{"staging", "marts"}, TriggerAfterPipelineSlug: "orders", DbtSelector: "tag:daily",
	})))
	off := false
	must(c.Workflows.CreateWorkflow(ctx, connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Slug: "nightly", Description: "Load, then build.", Schedule: "0 2 * * *", Enabled: &off,
		Steps: []*workflowv1.WorkflowStep{{Kind: "pipeline", RefSlug: "orders"}, {Kind: "transformation", RefSlug: "marts"}},
	})))
}

func TestZeroDiffAgainstFake(t *testing.T) {
	providerDir := buildProvider(t)
	for _, bin := range []string{"terraform", "tofu"} {
		t.Run(bin, func(t *testing.T) {
			path, err := exec.LookPath(bin)
			if err != nil {
				if os.Getenv("CI") != "" {
					t.Fatalf("%s is not on PATH; CI installs both", bin)
				}
				t.Skipf("%s is not on PATH", bin)
			}
			srv := fakeserver.New(token)
			srv.InspectToken = inspectToken
			hs := httptest.NewServer(srv.Handler())
			defer hs.Close()
			seed(t, srv, provider.NewClient(hs.URL, token, "test", nil))

			var out strings.Builder
			res, err := zerodiff.Run(context.Background(), zerodiff.Options{
				Binary: path, ProviderDir: providerDir, WorkDir: t.TempDir(),
				URL: hs.URL, Token: inspectToken, Verbose: true, Out: &out,
			})
			t.Log(out.String())
			if err != nil {
				t.Fatal(err)
			}
			if res.Imported != 6 || len(res.Diffs) != 0 {
				t.Fatalf("imported %d of 6, %d diffs", res.Imported, len(res.Diffs))
			}
		})
	}
}

// The check must fail on a diff, and say which attribute.
func TestAnalyseReportsDiffs(t *testing.T) {
	plan := `{"resource_changes":[
	  {"address":"fairtier_pipeline.orders","type":"fairtier_pipeline","change":{"actions":["no-op"],"importing":{"id":"orders"},"before":{},"after":{}}},
	  {"address":"fairtier_workflow.nightly","type":"fairtier_workflow","change":{"actions":["update"],"importing":{"id":"nightly"},
	    "before":{"name":"nightly","schedule":"0 2 * * *","version":"7"},"after":{"name":"nightly","schedule":"0 3 * * *"},"after_unknown":{"version":true}}}
	]}`
	rs := []zerodiff.Resource{{Type: "fairtier_pipeline", Name: "orders"}, {Type: "fairtier_workflow", Name: "nightly"}}
	diffs, imported, err := zerodiff.Analyse([]byte(plan), rs)
	if err != nil {
		t.Fatal(err)
	}
	if imported != 2 || len(diffs) != 1 {
		t.Fatalf("imported %d, diffs %v", imported, diffs)
	}
	got := strings.Join(diffs[0].Attributes, "|")
	if got != "schedule|version (known after apply)" {
		t.Fatalf("attributes %q", got)
	}
}

func TestConfigurationLabels(t *testing.T) {
	cfg := zerodiff.Configuration([]zerodiff.Resource{{Type: "fairtier_pipeline", Name: "2024-budget"}})
	if !strings.Contains(cfg, "to = fairtier_pipeline._2024-budget") || !strings.Contains(cfg, `id = "2024-budget"`) {
		t.Fatal(cfg)
	}
}

func TestOutputHidesWorkspaceContents(t *testing.T) {
	out := zerodiff.Summaries("  # fairtier_pipeline.crm will be imported\n  source_config = jsonencode({ host = \"db.example.com\" })\n╷\n│ Error: Reading pipeline failed\n│ \n│ Reading pipeline \"crm\": unavailable\n╵\n")
	if strings.Contains(out, "crm") || strings.Contains(out, "db.example.com") || !strings.Contains(out, "Error: Reading pipeline failed") {
		t.Fatalf("summaries kept too much or too little:\n%s", out)
	}
	red := zerodiff.Redact("dial tcp: lookup ws.example.com: no such host; POST https://ws.example.com:8443/api/x ftw_secret",
		"https://ws.example.com:8443/api", "ftw_secret")
	if strings.Contains(red, "ws.example.com") || strings.Contains(red, "ftw_secret") {
		t.Fatalf("redact left the address or token: %s", red)
	}
}
