package provider

import (
	"context"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework-validators/int64validator"
	"github.com/hashicorp/terraform-plugin-framework-validators/listvalidator"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/booldefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringdefault"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"

	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"google.golang.org/protobuf/proto"
)

// NewWorkflowResource is the fairtier_workflow resource.
func NewWorkflowResource() resource.Resource { return &workflowResource{} }

type workflowResource struct{ client *Client }

var (
	_ resource.ResourceWithImportState = (*workflowResource)(nil)
	_ resource.ResourceWithModifyPlan  = (*workflowResource)(nil)
)

// A step's failure policy for a new step: what the workspace stores when a
// create, or an update adding the step, leaves a field out.
const (
	defaultRetries           = 0
	defaultRetryDelaySeconds = 0
	defaultOnFailure         = "stop"
)

type workflowModel struct {
	ID          types.String        `tfsdk:"id"`
	Name        types.String        `tfsdk:"name"`
	UID         types.String        `tfsdk:"uid"`
	DisplayName types.String        `tfsdk:"display_name"`
	Description types.String        `tfsdk:"description"`
	Schedule    types.String        `tfsdk:"schedule"`
	Enabled     types.Bool          `tfsdk:"enabled"`
	Steps       []workflowStepModel `tfsdk:"steps"`
	Version     types.String        `tfsdk:"version"`
}

type workflowStepModel struct {
	Kind              types.String `tfsdk:"kind"`
	Target            types.String `tfsdk:"target"`
	Retries           types.Int64  `tfsdk:"retries"`
	RetryDelaySeconds types.Int64  `tfsdk:"retry_delay_seconds"`
	OnFailure         types.String `tfsdk:"on_failure"`
}

// key is what the workspace matches a step to its stored one by: its kind
// and its target (the workspace uses the target's id; a name is fixed for
// its resource's life, so the name is the same match).
func (s workflowStepModel) key() string { return s.Kind.ValueString() + "/" + s.Target.ValueString() }

func (r *workflowResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_workflow"
}

func (r *workflowResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "A workflow: a named, linear list of steps, each running a pipeline or a transformation, " +
			"on at most one schedule. Kept in the workspace's transformations repository as workflows/<name>.yaml.",
		Attributes: map[string]schema.Attribute{
			"id":           idAttribute(),
			"name":         nameAttribute("workflow"),
			"uid":          uidAttribute("workflow"),
			"display_name": displayNameAttribute("workflow"),
			"description": schema.StringAttribute{
				Optional: true, Computed: true, Default: stringdefault.StaticString(""),
			},
			"schedule": schema.StringAttribute{
				Description: "A five-field cron expression (UTC), or empty for manual runs only.",
				Optional:    true, Computed: true, Default: stringdefault.StaticString(""),
				Validators: scheduleValidators(),
			},
			"enabled": schema.BoolAttribute{
				Description: "Whether the schedule is on. A disabled workflow still runs when triggered by hand.",
				Optional:    true, Computed: true, Default: booldefault.StaticBool(true),
			},
			"steps": schema.ListNestedAttribute{
				Description: "The steps in run order: 1 to 20, each pipeline or transformation at most once.",
				Required:    true,
				Validators:  []validator.List{listvalidator.SizeBetween(1, 20)},
				NestedObject: schema.NestedAttributeObject{
					Attributes: map[string]schema.Attribute{
						"kind": schema.StringAttribute{
							Description: `"pipeline" or "transformation".`,
							Required:    true,
							Validators:  []validator.String{stringvalidator.OneOf("pipeline", "transformation")},
						},
						"target": schema.StringAttribute{
							Description: "The name of the pipeline or transformation the step runs.",
							Required:    true,
							Validators:  nameValidators(),
						},
						"retries": schema.Int64Attribute{
							Description: "How many times a failed attempt is run again before the step counts as failed: " +
								"0 to 5. Each attempt is a run of its own of the target. Left out, the workspace keeps " +
								"the value its step for the same target has (0 for a new step), and so does the plan.",
							Optional: true, Computed: true,
							Validators: []validator.Int64{int64validator.Between(0, 5)},
						},
						"retry_delay_seconds": schema.Int64Attribute{
							Description: "Seconds to wait before the first retry, doubled before each further one " +
								"(60 with 3 retries: 60, 120, 240): 0 to 3600. Left out: as retries.",
							Optional: true, Computed: true,
							Validators: []validator.Int64{int64validator.Between(0, 3600)},
						},
						"on_failure": schema.StringAttribute{
							Description: `What a step that still fails after its retries does to the run: "stop" skips ` +
								`every later step, "continue" runs them anyway (the run still ends failed). Left ` +
								`out: as retries ("stop" for a new step).`,
							Optional: true, Computed: true,
							Validators: []validator.String{stringvalidator.OneOf("stop", "continue")},
						},
					},
				},
			},
			"version": versionAttribute("workflow"),
		},
	}
}

func (r *workflowResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	r.client = clientFrom(req.ProviderData, &resp.Diagnostics)
}

func (r *workflowResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	importByName(ctx, req, resp)
}

// ModifyPlan plans a step's failure-policy fields the configuration leaves
// out as the workspace will store them: an absent field keeps the value of
// the stored step that runs the same target, wherever that step moves to,
// and a new step gets the defaults. A field left out is therefore never a
// diff, whatever the console set it to; one that is set is, whenever the
// workspace holds another value.
func (r *workflowResource) ModifyPlan(ctx context.Context, req resource.ModifyPlanRequest, resp *resource.ModifyPlanResponse) {
	if req.Plan.Raw.IsNull() {
		return
	}
	// A list of steps not known yet (built from another resource's
	// attributes) is planned as unknown, as the framework has it.
	planSteps, ok := knownSteps(ctx, req.Plan, &resp.Diagnostics)
	if !ok {
		return
	}
	configSteps, ok := knownSteps(ctx, req.Config, &resp.Diagnostics)
	if !ok || len(configSteps) != len(planSteps) {
		return
	}
	stored := map[string]workflowStepModel{}
	if !req.State.Raw.IsNull() {
		// An update. A replace (a new name) plans here first as an update;
		// Terraform then plans its create again with no prior state, where
		// every step is new and gets the defaults.
		var state workflowModel
		resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
		if resp.Diagnostics.HasError() {
			return
		}
		for _, st := range state.Steps {
			stored[st.key()] = st
		}
	}
	for i, c := range configSteps {
		p := &planSteps[i]
		old, found := stored[p.key()]
		if !found {
			old = workflowStepModel{
				Retries:           types.Int64Value(defaultRetries),
				RetryDelaySeconds: types.Int64Value(defaultRetryDelaySeconds),
				OnFailure:         types.StringValue(defaultOnFailure),
			}
		}
		if p.Kind.IsUnknown() || p.Target.IsUnknown() {
			// Which stored step it keeps from is not known yet.
			old = workflowStepModel{
				Retries: types.Int64Unknown(), RetryDelaySeconds: types.Int64Unknown(), OnFailure: types.StringUnknown(),
			}
		}
		if c.Retries.IsNull() {
			p.Retries = old.Retries
		}
		if c.RetryDelaySeconds.IsNull() {
			p.RetryDelaySeconds = old.RetryDelaySeconds
		}
		if c.OnFailure.IsNull() {
			p.OnFailure = old.OnFailure
		}
	}
	resp.Diagnostics.Append(resp.Plan.SetAttribute(ctx, path.Root("steps"), planSteps)...)
}

// knownSteps reads the steps of a plan or configuration, reporting false
// when the list or one of its steps is not known yet.
func knownSteps(ctx context.Context, from interface {
	GetAttribute(context.Context, path.Path, any) diag.Diagnostics
}, diags *diag.Diagnostics,
) ([]workflowStepModel, bool) {
	var list types.List
	diags.Append(from.GetAttribute(ctx, path.Root("steps"), &list)...)
	if diags.HasError() || list.IsNull() || list.IsUnknown() {
		return nil, false
	}
	for _, e := range list.Elements() {
		if e.IsUnknown() {
			return nil, false
		}
	}
	var steps []workflowStepModel
	diags.Append(list.ElementsAs(ctx, &steps, false)...)
	return steps, !diags.HasError()
}

// workflowSteps is the steps of a save: a failure-policy field the
// configuration leaves out is sent absent, so the workspace keeps the
// stored step's (ModifyPlan planned that value).
func workflowSteps(config workflowModel) []*workflowv1.WorkflowStep {
	steps := make([]*workflowv1.WorkflowStep, 0, len(config.Steps))
	for _, s := range config.Steps {
		step := &workflowv1.WorkflowStep{Kind: s.Kind.ValueString(), RefSlug: s.Target.ValueString()}
		if !s.Retries.IsNull() {
			step.Retries = proto.Int32(int32(s.Retries.ValueInt64())) //nolint:gosec // validated 0..5
		}
		if !s.RetryDelaySeconds.IsNull() {
			step.RetryDelaySeconds = proto.Int32(int32(s.RetryDelaySeconds.ValueInt64())) //nolint:gosec // validated 0..3600
		}
		if !s.OnFailure.IsNull() {
			step.OnFailure = proto.String(s.OnFailure.ValueString())
		}
		steps = append(steps, step)
	}
	return steps
}

// policyUnsupported reports an error when the configuration sets a step's
// failure policy and the workspace's answer has none: a workspace before
// 0.93.0 ignores the fields, and would store the workflow without them.
// A workspace answers the policy on every step or on none, so the first
// step says which.
func policyUnsupported(diags *diag.Diagnostics, config workflowModel, w *workflowv1.Workflow) {
	if len(w.GetSteps()) == 0 || w.GetSteps()[0].Retries != nil {
		return
	}
	for _, s := range config.Steps {
		if !s.Retries.IsNull() || !s.RetryDelaySeconds.IsNull() || !s.OnFailure.IsNull() {
			diags.AddAttributeError(path.Root("steps"), "Step failure policies need workspace-api 0.93.0",
				"This workspace predates a step's retries, retry_delay_seconds and on_failure: it saved the "+
					"workflow without them. Leave them out of the configuration, or upgrade the workspace.")
			return
		}
	}
}

func (r *workflowResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan, config workflowModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	enabled := plan.Enabled.ValueBool()
	out, err := r.client.Workflows.CreateWorkflow(ctx, connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Slug:        plan.Name.ValueString(),
		DisplayName: plan.DisplayName.ValueString(),
		Description: plan.Description.ValueString(),
		Schedule:    plan.Schedule.ValueString(),
		Enabled:     &enabled,
		Steps:       workflowSteps(config),
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Creating workflow", plan.Name.ValueString(), err)
		return
	}
	// The answer is the workflow as stored, step targets by name included.
	resp.Diagnostics.Append(resp.State.Set(ctx, workflowFromAPI(out.Msg.GetWorkflow()))...)
	policyUnsupported(&resp.Diagnostics, config, out.Msg.GetWorkflow())
}

func (r *workflowResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state workflowModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	get := &workflowv1.GetWorkflowRequest{Id: state.UID.ValueString()}
	if get.Id == "" {
		get = &workflowv1.GetWorkflowRequest{Slug: state.Name.ValueString()}
	}
	out, err := r.client.Workflows.GetWorkflow(ctx, connect.NewRequest(get))
	if isNotFound(err) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		apiError(&resp.Diagnostics, "Reading workflow", state.Name.ValueString(), err)
		return
	}
	w := out.Msg.GetWorkflow()
	driftWarnings(&resp.Diagnostics, "workflow", w.GetSlug(), w.GetRefusedBlobSha(), w.GetDeletionPending())
	resp.Diagnostics.Append(resp.State.Set(ctx, workflowFromAPI(w))...)
}

func (r *workflowResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan, state, config workflowModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	out, err := r.client.Workflows.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
		Id:              state.UID.ValueString(),
		Slug:            state.Name.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
		DisplayName:     plan.DisplayName.ValueString(),
		Description:     plan.Description.ValueString(),
		Schedule:        plan.Schedule.ValueString(),
		Enabled:         plan.Enabled.ValueBool(),
		Steps:           workflowSteps(config),
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Updating workflow", plan.Name.ValueString(), err)
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, workflowFromAPI(out.Msg.GetWorkflow()))...)
	policyUnsupported(&resp.Diagnostics, config, out.Msg.GetWorkflow())
}

func (r *workflowResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state workflowModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Workflows.DeleteWorkflow(ctx, connect.NewRequest(&workflowv1.DeleteWorkflowRequest{
		Id:              state.UID.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
	}))
	if err != nil && !isNotFound(err) {
		apiError(&resp.Diagnostics, "Deleting workflow", state.Name.ValueString(), err)
	}
}

func workflowFromAPI(w *workflowv1.Workflow) workflowModel {
	m := workflowModel{
		ID:          types.StringValue(w.GetSlug()),
		Name:        types.StringValue(w.GetSlug()),
		UID:         types.StringValue(w.GetId()),
		DisplayName: types.StringValue(w.GetDisplayName()),
		Description: types.StringValue(w.GetDescription()),
		Schedule:    types.StringValue(w.GetSchedule()),
		Enabled:     types.BoolValue(w.GetEnabled()),
		Version:     types.StringValue(w.GetVersion()),
		Steps:       make([]workflowStepModel, 0, len(w.GetSteps())),
	}
	for _, s := range w.GetSteps() {
		// A workspace before 0.93.0 answers no policy: it has none, the
		// defaults' behaviour.
		onFailure := s.GetOnFailure()
		if onFailure == "" {
			onFailure = defaultOnFailure
		}
		m.Steps = append(m.Steps, workflowStepModel{
			Kind:              types.StringValue(s.GetKind()),
			Target:            types.StringValue(s.GetRefSlug()),
			Retries:           types.Int64Value(int64(s.GetRetries())),
			RetryDelaySeconds: types.Int64Value(int64(s.GetRetryDelaySeconds())),
			OnFailure:         types.StringValue(onFailure),
		})
	}
	return m
}
