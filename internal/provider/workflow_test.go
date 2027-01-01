package provider_test

import (
	"context"
	"fmt"
	"regexp"
	"testing"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/knownvalue"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/statecheck"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
	"github.com/hashicorp/terraform-plugin-testing/tfjsonpath"
	"google.golang.org/protobuf/proto"

	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"

	"github.com/fairtier/terraform-provider-fairtier/internal/provider"
)

// policy is a step's failure policy as the workspace holds it.
type policy struct {
	retries, delay int32
	onFailure      string
}

// storedPolicies reads the workflow's steps from the workspace, by target.
func storedPolicies(t *testing.T, c *provider.Client, slug string) map[string]policy {
	t.Helper()
	out, err := c.Workflows.GetWorkflow(context.Background(), connect.NewRequest(&workflowv1.GetWorkflowRequest{Slug: slug}))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]policy{}
	for _, s := range out.Msg.GetWorkflow().GetSteps() {
		got[s.GetRefSlug()] = policy{s.GetRetries(), s.GetRetryDelaySeconds(), s.GetOnFailure()}
	}
	return got
}

func expectPolicies(t *testing.T, c *provider.Client, slug string, want map[string]policy) resource.TestCheckFunc {
	return func(*terraform.State) error {
		got := storedPolicies(t, c, slug)
		for target, w := range want {
			if got[target] != w {
				return fmt.Errorf("step %s: the workspace holds %+v, want %+v", target, got[target], w)
			}
		}
		return nil
	}
}

// updateOutside changes the workflow's steps as another client would (the
// console, MCP): edit gets the stored steps and changes them in place.
// Fields it leaves nil are sent absent, as a client that predates them.
func updateOutside(t *testing.T, c *provider.Client, slug string, edit func([]*workflowv1.WorkflowStep) []*workflowv1.WorkflowStep) {
	t.Helper()
	ctx := context.Background()
	out, err := c.Workflows.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Slug: slug}))
	if err != nil {
		t.Fatal(err)
	}
	w := out.Msg.GetWorkflow()
	steps := make([]*workflowv1.WorkflowStep, 0, len(w.GetSteps()))
	for _, s := range w.GetSteps() {
		steps = append(steps, &workflowv1.WorkflowStep{Kind: s.GetKind(), RefSlug: s.GetRefSlug()})
	}
	_, err = c.Workflows.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
		Id: w.GetId(), ExpectedVersion: w.GetVersion(), DisplayName: w.GetDisplayName(),
		Description: w.GetDescription(), Schedule: w.GetSchedule(), Enabled: w.GetEnabled(),
		Steps: edit(steps),
	}))
	if err != nil {
		t.Fatal(err)
	}
}

const policyTargets = `
resource "fairtier_pipeline" "orders" {
  name          = "orders"
  source_type   = "rest_api"
  source_config = ` + restConfig + `
  dataset_name  = "shop"
}
resource "fairtier_transformation" "marts" {
  name = "marts"
}
`

// A step's retries, retry_delay_seconds and on_failure: set, changed,
// reset to the defaults by writing them, and put back after a change from
// outside. One left out is never a diff and is never cleared: the plan
// shows what the workspace keeps for that target, wherever the step moves.
func TestWorkflowStepPolicy(t *testing.T) {
	_, client, prov := fake(t)
	cfg := func(orders, marts string, martsFirst bool) string {
		steps := fmt.Sprintf(`[
    { kind = "pipeline", target = fairtier_pipeline.orders.name %s },
    { kind = "transformation", target = fairtier_transformation.marts.name %s },
  ]`, orders, marts)
		if martsFirst {
			steps = fmt.Sprintf(`[
    { kind = "transformation", target = fairtier_transformation.marts.name %s },
    { kind = "pipeline", target = fairtier_pipeline.orders.name %s },
  ]`, marts, orders)
		}
		return prov + policyTargets + `
resource "fairtier_workflow" "w" {
  name  = "nightly"
  steps = ` + steps + `
}
`
	}
	addr := "fairtier_workflow.w"
	step := func(i int, attr string) tfjsonpath.Path {
		return tfjsonpath.New("steps").AtSliceIndex(i).AtMapKey(attr)
	}
	stateOf := func(i int, p policy) []statecheck.StateCheck {
		return []statecheck.StateCheck{
			statecheck.ExpectKnownValue(addr, step(i, "retries"), knownvalue.Int64Exact(int64(p.retries))),
			statecheck.ExpectKnownValue(addr, step(i, "retry_delay_seconds"), knownvalue.Int64Exact(int64(p.delay))),
			statecheck.ExpectKnownValue(addr, step(i, "on_failure"), knownvalue.StringExact(p.onFailure)),
		}
	}
	defaults := policy{0, 0, "stop"}
	set := `, retries = 2, retry_delay_seconds = 60, on_failure = "continue"`
	changed := `, retries = 4, retry_delay_seconds = 30, on_failure = "continue"`
	reset := `, retries = 0, retry_delay_seconds = 0, on_failure = "stop"`
	updates := resource.ConfigPlanChecks{
		PreApply:             []plancheck.PlanCheck{plancheck.ExpectResourceAction(addr, plancheck.ResourceActionUpdate)},
		PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				// Set on one step; the other, left out, is a new step's
				// defaults.
				Config:            cfg(set, "", false),
				ConfigStateChecks: append(stateOf(0, policy{2, 60, "continue"}), stateOf(1, defaults)...),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
				Check: expectPolicies(t, client, "nightly", map[string]policy{
					"orders": {2, 60, "continue"}, "marts": defaults,
				}),
			},
			{
				Config:            cfg(changed, "", false),
				ConfigPlanChecks:  updates,
				ConfigStateChecks: stateOf(0, policy{4, 30, "continue"}),
				Check:             expectPolicies(t, client, "nightly", map[string]policy{"orders": {4, 30, "continue"}}),
			},
			{
				// Reset: written as the defaults. (Left out, the workspace
				// would keep 4, 30 and "continue".)
				Config:            cfg(reset, "", false),
				ConfigPlanChecks:  updates,
				ConfigStateChecks: stateOf(0, defaults),
				Check:             expectPolicies(t, client, "nightly", map[string]policy{"orders": defaults}),
			},
			{
				// Someone sets both steps' policies outside Terraform. The
				// configuration's orders step is a diff and is put back;
				// the marts step, left out, is not, and keeps what the
				// console set through the apply.
				PreConfig: func() {
					updateOutside(t, client, "nightly", func(s []*workflowv1.WorkflowStep) []*workflowv1.WorkflowStep {
						s[0].Retries, s[0].OnFailure = proto.Int32(3), proto.String("continue")
						s[1].Retries, s[1].RetryDelaySeconds = proto.Int32(5), proto.Int32(120)
						return s
					})
				},
				Config: cfg(reset, "", false),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{
						plancheck.ExpectResourceAction(addr, plancheck.ResourceActionUpdate),
						plancheck.ExpectKnownValue(addr, step(0, "retries"), knownvalue.Int64Exact(0)),
						plancheck.ExpectKnownValue(addr, step(1, "retries"), knownvalue.Int64Exact(5)),
					},
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
				ConfigStateChecks: append(stateOf(0, defaults), stateOf(1, policy{5, 120, "stop"})...),
				Check: expectPolicies(t, client, "nightly", map[string]policy{
					"orders": defaults, "marts": {5, 120, "stop"},
				}),
			},
			{
				// A change from outside to a field left out is no diff.
				PreConfig: func() {
					updateOutside(t, client, "nightly", func(s []*workflowv1.WorkflowStep) []*workflowv1.WorkflowStep {
						s[1].OnFailure = proto.String("continue")
						return s
					})
				},
				Config:   cfg(reset, "", false),
				PlanOnly: true,
			},
			{
				// The steps swap places: the left-out policy moves with its
				// target, as the workspace keeps it, not with its index.
				Config:            cfg(reset, "", true),
				ConfigPlanChecks:  updates,
				ConfigStateChecks: append(stateOf(0, policy{5, 120, "continue"}), stateOf(1, defaults)...),
				Check: expectPolicies(t, client, "nightly", map[string]policy{
					"orders": defaults, "marts": {5, 120, "continue"},
				}),
			},
			{ResourceName: addr, ImportState: true, ImportStateId: "nightly", ImportStateVerify: true},
		},
	})
}

// A step that is new to the workflow gets the defaults for the fields left
// out, even when a step it replaces had others.
func TestWorkflowStepPolicyNewStep(t *testing.T) {
	_, client, prov := fake(t)
	cfg := func(steps string) string {
		return prov + policyTargets + `
resource "fairtier_workflow" "w" {
  name  = "nightly"
  steps = ` + steps + `
}
`
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{Config: cfg(`[{ kind = "pipeline", target = fairtier_pipeline.orders.name, retries = 3 }]`)},
			{
				Config: cfg(`[{ kind = "transformation", target = fairtier_transformation.marts.name }]`),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue("fairtier_workflow.w", tfjsonpath.New("steps").AtSliceIndex(0).AtMapKey("retries"),
						knownvalue.Int64Exact(0)),
				},
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
				Check: expectPolicies(t, client, "nightly", map[string]policy{"marts": {0, 0, "stop"}}),
			},
		},
	})
}

func TestWorkflowStepPolicyValidation(t *testing.T) {
	_, _, prov := fake(t)
	for _, bad := range []string{`retries = 6`, `retries = -1`, `retry_delay_seconds = 3601`, `on_failure = ""`, `on_failure = "skip"`} {
		t.Run(bad, func(t *testing.T) {
			resource.UnitTest(t, resource.TestCase{
				ProtoV6ProviderFactories: factories(),
				Steps: []resource.TestStep{{
					Config: prov + `
resource "fairtier_workflow" "w" {
  name  = "w"
  steps = [{ kind = "pipeline", target = "p", ` + bad + ` }]
}
`,
					ExpectError: regexp.MustCompile(`Invalid Attribute Value`),
				}},
			})
		})
	}
}

// A workspace before 0.93.0 has no step failure policy: one left out reads
// as the defaults, one that is set fails the apply and says why.
func TestWorkflowStepPolicyOldWorkspace(t *testing.T) {
	_, _, prov := fakeOf(t, true)
	cfg := func(policy string) string {
		return prov + policyTargets + `
resource "fairtier_workflow" "w" {
  name  = "nightly"
  steps = [{ kind = "pipeline", target = fairtier_pipeline.orders.name ` + policy + ` }]
}
`
	}
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{
				Config: cfg(""),
				ConfigStateChecks: []statecheck.StateCheck{
					statecheck.ExpectKnownValue("fairtier_workflow.w", tfjsonpath.New("steps").AtSliceIndex(0).AtMapKey("on_failure"),
						knownvalue.StringExact("stop")),
				},
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
			},
			{
				Config:      cfg(`, retries = 2`),
				ExpectError: regexp.MustCompile(`Step failure policies need workspace-api 0.93.0`),
			},
		},
	})
}

// A replace creates: every step is new and gets the defaults for the
// fields left out, whatever the replaced workflow held.
func TestWorkflowStepPolicyReplace(t *testing.T) {
	_, client, prov := fake(t)
	cfg := func(name string) string {
		return prov + policyTargets + `
resource "fairtier_workflow" "w" {
  name  = "` + name + `"
  steps = [{ kind = "pipeline", target = fairtier_pipeline.orders.name }]
}
`
	}
	addr := "fairtier_workflow.w"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{
			{Config: cfg("nightly")},
			{
				PreConfig: func() {
					updateOutside(t, client, "nightly", func(s []*workflowv1.WorkflowStep) []*workflowv1.WorkflowStep {
						s[0].Retries = proto.Int32(4)
						return s
					})
				},
				Config: cfg("nightly-v2"),
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PreApply: []plancheck.PlanCheck{
						plancheck.ExpectResourceAction(addr, plancheck.ResourceActionReplace),
						plancheck.ExpectKnownValue(addr, tfjsonpath.New("steps").AtSliceIndex(0).AtMapKey("retries"), knownvalue.Int64Exact(0)),
					},
					PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
				},
				Check: expectPolicies(t, client, "nightly-v2", map[string]policy{"orders": {0, 0, "stop"}}),
			},
		},
	})
}

// A step whose target is not known at plan time has its left-out policy
// planned as unknown; a set one stays as written.
func TestWorkflowStepPolicyUnknownTarget(t *testing.T) {
	_, _, prov := fake(t)
	addr := "fairtier_workflow.w"
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: factories(),
		Steps: []resource.TestStep{{
			Config: prov + policyTargets + `
resource "terraform_data" "target" {
  input = fairtier_transformation.marts.name
}
resource "fairtier_workflow" "w" {
  name  = "nightly"
  steps = [{ kind = "transformation", target = terraform_data.target.output, on_failure = "continue" }]
}
`,
			ConfigPlanChecks: resource.ConfigPlanChecks{
				PreApply: []plancheck.PlanCheck{
					plancheck.ExpectUnknownValue(addr, tfjsonpath.New("steps").AtSliceIndex(0).AtMapKey("retries")),
					plancheck.ExpectKnownValue(addr, tfjsonpath.New("steps").AtSliceIndex(0).AtMapKey("on_failure"), knownvalue.StringExact("continue")),
				},
				PostApplyPostRefresh: []plancheck.PlanCheck{plancheck.ExpectEmptyPlan()},
			},
			ConfigStateChecks: []statecheck.StateCheck{
				statecheck.ExpectKnownValue(addr, tfjsonpath.New("steps").AtSliceIndex(0).AtMapKey("retries"), knownvalue.Int64Exact(0)),
			},
		}},
	})
}
