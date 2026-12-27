package provider

import (
	"context"

	"connectrpc.com/connect"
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
)

// NewWorkflowResource is the fairtier_workflow resource.
func NewWorkflowResource() resource.Resource { return &workflowResource{} }

type workflowResource struct{ client *Client }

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
	Kind   types.String `tfsdk:"kind"`
	Target types.String `tfsdk:"target"`
}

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

func workflowSteps(m workflowModel) []*workflowv1.WorkflowStep {
	steps := make([]*workflowv1.WorkflowStep, 0, len(m.Steps))
	for _, s := range m.Steps {
		steps = append(steps, &workflowv1.WorkflowStep{Kind: s.Kind.ValueString(), RefSlug: s.Target.ValueString()})
	}
	return steps
}

func (r *workflowResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan workflowModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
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
		Steps:       workflowSteps(plan),
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Creating workflow", plan.Name.ValueString(), err)
		return
	}
	created := out.Msg.GetWorkflow()
	// Saved from here on: record it first, so a failed read leaves it in
	// state rather than orphaned in the workspace.
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathID, created.GetSlug())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathName, created.GetSlug())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("uid"), created.GetId())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("version"), created.GetVersion())...)
	r.readInto(ctx, created.GetId(), plan.Name.ValueString(), &resp.State, &resp.Diagnostics)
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
	var plan, state workflowModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Workflows.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
		Id:              state.UID.ValueString(),
		Slug:            state.Name.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
		DisplayName:     plan.DisplayName.ValueString(),
		Description:     plan.Description.ValueString(),
		Schedule:        plan.Schedule.ValueString(),
		Enabled:         plan.Enabled.ValueBool(),
		Steps:           workflowSteps(plan),
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Updating workflow", plan.Name.ValueString(), err)
		return
	}
	r.readInto(ctx, state.UID.ValueString(), plan.Name.ValueString(), &resp.State, &resp.Diagnostics)
}

// readInto reads the workflow back after a save rather than trusting the
// save's answer, as the other resources do: a Get is what the next plan
// compares against.
func (r *workflowResource) readInto(ctx context.Context, uid, name string, st interface {
	Set(context.Context, any) diag.Diagnostics
}, diags *diag.Diagnostics,
) {
	out, err := r.client.Workflows.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: uid}))
	if err != nil {
		apiError(diags, "Reading workflow after saving it", name, err)
		return
	}
	diags.Append(st.Set(ctx, workflowFromAPI(out.Msg.GetWorkflow()))...)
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
		m.Steps = append(m.Steps, workflowStepModel{
			Kind:   types.StringValue(s.GetKind()),
			Target: types.StringValue(s.GetRefSlug()),
		})
	}
	return m
}
