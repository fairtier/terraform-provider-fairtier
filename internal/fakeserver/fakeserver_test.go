package fakeserver_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	"github.com/fairtier/workspace-api/proto/transformation/v1/transformationv1connect"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/proto/workflow/v1/workflowv1connect"
	"google.golang.org/protobuf/proto"

	"github.com/fairtier/terraform-provider-fairtier/internal/fakeserver"
)

const token = "ftw_test"

type bearer struct{ rt http.RoundTripper }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+token)
	return b.rt.RoundTrip(r)
}

// workspace serves a fake with a pipeline "orders" and a transformation
// "marts", and returns its workflow client.
func workspace(t *testing.T, legacy bool) workflowv1connect.WorkflowServiceClient {
	t.Helper()
	srv := fakeserver.New(token)
	srv.Legacy = legacy
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)
	hc := &http.Client{Transport: bearer{http.DefaultTransport}}
	ctx := context.Background()
	if _, err := pipelinev1connect.NewPipelineServiceClient(hc, hs.URL).CreatePipeline(ctx,
		connect.NewRequest(&pipelinev1.CreatePipelineRequest{
			Slug: "orders", SourceType: "rest_api", SourceConfig: `{"resources":["orders"]}`, DatasetName: "shop",
		})); err != nil {
		t.Fatal(err)
	}
	if _, err := transformationv1connect.NewTransformationServiceClient(hc, hs.URL).CreateTransformation(ctx,
		connect.NewRequest(&transformationv1.CreateTransformationRequest{Slug: "marts"})); err != nil {
		t.Fatal(err)
	}
	return workflowv1connect.NewWorkflowServiceClient(hc, hs.URL)
}

func pipelineStep() *workflowv1.WorkflowStep {
	return &workflowv1.WorkflowStep{Kind: "pipeline", RefSlug: "orders"}
}

func transformationStep() *workflowv1.WorkflowStep {
	return &workflowv1.WorkflowStep{Kind: "transformation", RefSlug: "marts"}
}

type policy struct {
	retries, delay int32
	onFailure      string
}

func policies(w *workflowv1.Workflow) map[string]policy {
	out := map[string]policy{}
	for _, s := range w.GetSteps() {
		out[s.GetRefSlug()] = policy{s.GetRetries(), s.GetRetryDelaySeconds(), s.GetOnFailure()}
	}
	return out
}

// The fake keeps a step's failure policy as workspace-api's
// keepStepPolicies does: an absent field keeps the stored step's of the
// same target, wherever it moves; a new step gets the defaults; a read
// always sets all three.
func TestStepPolicyKeep(t *testing.T) {
	c := workspace(t, false)
	ctx := context.Background()
	p := pipelineStep()
	p.Retries, p.RetryDelaySeconds, p.OnFailure = proto.Int32(3), proto.Int32(60), proto.String("continue")
	created, err := c.CreateWorkflow(ctx, connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Slug: "nightly", Steps: []*workflowv1.WorkflowStep{p},
	}))
	if err != nil {
		t.Fatal(err)
	}
	w := created.Msg.GetWorkflow()
	if got := policies(w)["orders"]; got != (policy{3, 60, "continue"}) {
		t.Fatalf("created: %+v", got)
	}

	// Absent fields, the step moved behind a new one: kept by target; the
	// new step has the defaults, every field set.
	q := pipelineStep()
	q.RetryDelaySeconds = proto.Int32(10)
	updated, err := c.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
		Id: w.GetId(), ExpectedVersion: w.GetVersion(), Enabled: true,
		Steps: []*workflowv1.WorkflowStep{transformationStep(), q},
	}))
	if err != nil {
		t.Fatal(err)
	}
	w = updated.Msg.GetWorkflow()
	if got := policies(w); got["orders"] != (policy{3, 10, "continue"}) || got["marts"] != (policy{0, 0, "stop"}) {
		t.Fatalf("updated: %+v", got)
	}
	for _, s := range w.GetSteps() {
		if s.Retries == nil || s.RetryDelaySeconds == nil || s.OnFailure == nil {
			t.Fatalf("step %s answered without its policy", s.GetRefSlug())
		}
	}

	// on_failure "" is stop.
	r := pipelineStep()
	r.OnFailure = proto.String("")
	updated, err = c.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
		Id: w.GetId(), ExpectedVersion: w.GetVersion(), Enabled: true, Steps: []*workflowv1.WorkflowStep{r},
	}))
	if err != nil {
		t.Fatal(err)
	}
	w = updated.Msg.GetWorkflow()
	if got := policies(w)["orders"]; got != (policy{3, 10, "stop"}) {
		t.Fatalf("on_failure empty: %+v", got)
	}

	// A step removed and added back is new: the defaults.
	for _, steps := range [][]*workflowv1.WorkflowStep{{transformationStep()}, {pipelineStep()}} {
		updated, err = c.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
			Id: w.GetId(), ExpectedVersion: w.GetVersion(), Enabled: true, Steps: steps,
		}))
		if err != nil {
			t.Fatal(err)
		}
		w = updated.Msg.GetWorkflow()
	}
	if got := policies(w)["orders"]; got != (policy{0, 0, "stop"}) {
		t.Fatalf("re-added: %+v", got)
	}
}

func TestStepPolicyRefused(t *testing.T) {
	c := workspace(t, false)
	for name, edit := range map[string]func(*workflowv1.WorkflowStep){
		"retries":     func(s *workflowv1.WorkflowStep) { s.Retries = proto.Int32(6) },
		"delay":       func(s *workflowv1.WorkflowStep) { s.RetryDelaySeconds = proto.Int32(3601) },
		"negative":    func(s *workflowv1.WorkflowStep) { s.Retries = proto.Int32(-1) },
		"on_failure":  func(s *workflowv1.WorkflowStep) { s.OnFailure = proto.String("skip") },
		"delay below": func(s *workflowv1.WorkflowStep) { s.RetryDelaySeconds = proto.Int32(-1) },
	} {
		t.Run(name, func(t *testing.T) {
			s := pipelineStep()
			edit(s)
			_, err := c.CreateWorkflow(context.Background(), connect.NewRequest(&workflowv1.CreateWorkflowRequest{
				Slug: "w", Steps: []*workflowv1.WorkflowStep{s},
			}))
			if connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatalf("got %v, want INVALID_ARGUMENT", err)
			}
		})
	}
}

// As a workspace before 0.93.0: the fields are ignored and never answered.
func TestStepPolicyLegacy(t *testing.T) {
	c := workspace(t, true)
	p := pipelineStep()
	p.Retries = proto.Int32(3)
	out, err := c.CreateWorkflow(context.Background(), connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Slug: "nightly", Steps: []*workflowv1.WorkflowStep{p},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if s := out.Msg.GetWorkflow().GetSteps()[0]; s.Retries != nil || s.RetryDelaySeconds != nil || s.OnFailure != nil {
		t.Fatalf("legacy answered a policy: %v", s)
	}
}
