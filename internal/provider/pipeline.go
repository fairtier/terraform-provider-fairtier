package provider

import (
	"context"
	"encoding/json"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/booldefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringdefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
)

// NewPipelineResource is the fairtier_pipeline resource.
func NewPipelineResource() resource.Resource { return &pipelineResource{} }

type pipelineResource struct{ client *Client }

var (
	_ resource.ResourceWithImportState = (*pipelineResource)(nil)
	_ resource.ResourceWithModifyPlan  = (*pipelineResource)(nil)
)

type pipelineModel struct {
	ID                           types.String         `tfsdk:"id"`
	Name                         types.String         `tfsdk:"name"`
	UID                          types.String         `tfsdk:"uid"`
	DisplayName                  types.String         `tfsdk:"display_name"`
	SourceType                   types.String         `tfsdk:"source_type"`
	SourceConfig                 jsontypes.Normalized `tfsdk:"source_config"`
	SourceCredentials            types.String         `tfsdk:"source_credentials"`
	Connection                   types.String         `tfsdk:"connection_name"`
	DatasetName                  types.String         `tfsdk:"dataset_name"`
	Schedule                     types.String         `tfsdk:"schedule"`
	WriteDisposition             types.String         `tfsdk:"write_disposition"`
	MergeStrategy                types.String         `tfsdk:"merge_strategy"`
	Enabled                      types.Bool           `tfsdk:"enabled"`
	DltName                      types.String         `tfsdk:"dlt_name"`
	HasCredentials               types.Bool           `tfsdk:"has_credentials"`
	SourceCredentialsFingerprint types.String         `tfsdk:"source_credentials_fingerprint"`
	Version                      types.String         `tfsdk:"version"`
}

func (r *pipelineResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_pipeline"
}

func (r *pipelineResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "A pipeline: a declarative dlt ingestion job that loads one source into Iceberg tables. Kept in " +
			"the workspace's pipelines repository as pipelines/<name>.yaml. Destroying it archives it: its run " +
			"history is kept, and the name is free again.",
		Attributes: map[string]schema.Attribute{
			"id":           idAttribute(),
			"name":         nameAttribute("pipeline"),
			"uid":          uidAttribute("pipeline"),
			"display_name": displayNameAttribute("pipeline"),
			"source_type": schema.StringAttribute{
				Description: "What the pipeline reads: rest_api, sql_database, filesystem, google_sheets, duckdb or " +
					"file_upload. Fixed at create: a pipeline that reads another source is a new pipeline.",
				Required: true,
				Validators: []validator.String{stringvalidator.OneOf(
					"rest_api", "sql_database", "filesystem", "google_sheets", "duckdb", "file_upload")},
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"source_config": schema.StringAttribute{
				Description: "The source's settings as JSON (use jsonencode), in the shape of source_type; never a " +
					"secret. Compared as JSON, not as text: the workspace stores it with its own key order.",
				CustomType: jsontypes.NormalizedType{},
				Required:   true,
			},
			"source_credentials": schema.StringAttribute{
				Description: "The source's credentials as JSON. Write-only on the workspace: never read back, so " +
					"they are kept in state as given (sensitive). Unset leaves whatever the workspace holds; " +
					"removing them from a configuration that set them drops them. A change made outside " +
					"Terraform shows as a diff through source_credentials_fingerprint.",
				Optional:   true,
				Sensitive:  true,
				Validators: []validator.String{stringvalidator.ConflictsWith(path.MatchRoot("connection_name"))},
			},
			"connection_name": schema.StringAttribute{
				Description: "The name of the workspace connection whose authorization the pipeline uses, in place " +
					"of source_credentials.",
				Optional:   true,
				Validators: nameValidators(),
			},
			"dataset_name": schema.StringAttribute{
				Description: "The namespace the tables are written to.",
				Required:    true,
				Validators:  []validator.String{stringvalidator.LengthAtLeast(1)},
			},
			"schedule": schema.StringAttribute{
				Description: "A five-field cron expression (UTC), or empty for manual runs only.",
				Optional:    true, Computed: true, Default: stringdefault.StaticString(""),
				Validators: scheduleValidators(),
			},
			"write_disposition": schema.StringAttribute{
				Description: `How a run writes its rows: "append", "replace" or "merge".`,
				Optional:    true, Computed: true, Default: stringdefault.StaticString("append"),
				Validators: []validator.String{stringvalidator.OneOf("append", "replace", "merge")},
			},
			"merge_strategy": schema.StringAttribute{
				Description: `dlt's merge strategy for write_disposition "merge"; empty is dlt's default (delete-insert).`,
				Optional:    true, Computed: true, Default: stringdefault.StaticString(""),
			},
			"enabled": schema.BoolAttribute{
				Description: "Whether the schedule runs.",
				Optional:    true, Computed: true, Default: booldefault.StaticBool(true),
			},
			"dlt_name": schema.StringAttribute{
				Description:   "The name dlt keeps the pipeline's load state under; stamped at create, never changed.",
				Computed:      true,
				PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
			},
			"has_credentials": schema.BoolAttribute{
				Description: "Whether the workspace holds source credentials for the pipeline.",
				Computed:    true,
			},
			"source_credentials_fingerprint": schema.StringAttribute{
				Description: "A keyed fingerprint of the stored credentials, never the credentials; it changes " +
					"whenever they do.",
				Computed: true,
			},
			"version": versionAttribute("pipeline"),
		},
	}
}

// ModifyPlan refuses a sql_database source_config without "backend" where
// the workspace would put one back: CreatePipeline fills in "pyarrow" when a
// new pipeline has none, and UpdatePipeline keeps the stored backend when an
// update leaves it out. Either way the pipeline would read back with a
// source_config other than the plan's. A pipeline that has no backend (one
// adopted from a file without it) may stay without one.
func (r *pipelineResource) ModifyPlan(ctx context.Context, req resource.ModifyPlanRequest, resp *resource.ModifyPlanResponse) {
	if req.Plan.Raw.IsNull() {
		return
	}
	var plan pipelineModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() || plan.SourceType.ValueString() != "sql_database" ||
		plan.SourceConfig.IsUnknown() || plan.SourceConfig.IsNull() || hasBackend(plan.SourceConfig.ValueString()) {
		return
	}
	if !req.State.Raw.IsNull() && len(resp.RequiresReplace) == 0 {
		// An update: the workspace keeps a stored backend only for a
		// sql_database pipeline that has one. (A replace is a create.)
		var state pipelineModel
		resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
		if resp.Diagnostics.HasError() || state.SourceType.ValueString() != "sql_database" ||
			!hasBackend(state.SourceConfig.ValueString()) {
			return
		}
	}
	resp.Diagnostics.AddAttributeError(path.Root("source_config"), "sql_database needs an explicit backend",
		`Set "backend" in source_config: the workspace fills in "pyarrow" when a new pipeline has none, and keeps `+
			"the stored backend when an update leaves it out, so the pipeline would differ from the plan.")
}

func hasBackend(config string) bool {
	var m map[string]any
	if err := json.Unmarshal([]byte(config), &m); err != nil {
		return true // not ours to judge: jsontypes reports invalid JSON itself
	}
	// Null is absent to the workspace, as it is here.
	v, ok := m["backend"]
	return ok && v != nil
}

func (r *pipelineResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	r.client = clientFrom(req.ProviderData, &resp.Diagnostics)
}

func (r *pipelineResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	importByName(ctx, req, resp)
}

func (r *pipelineResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan pipelineModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	out, err := r.client.Pipelines.CreatePipeline(ctx, connect.NewRequest(&pipelinev1.CreatePipelineRequest{
		Slug:              plan.Name.ValueString(),
		DisplayName:       plan.DisplayName.ValueString(),
		SourceType:        plan.SourceType.ValueString(),
		SourceConfig:      plan.SourceConfig.ValueString(),
		SourceCredentials: plan.SourceCredentials.ValueString(),
		ConnectionSlug:    plan.Connection.ValueString(),
		DatasetName:       plan.DatasetName.ValueString(),
		Schedule:          plan.Schedule.ValueString(),
		WriteDisposition:  plan.WriteDisposition.ValueString(),
		MergeStrategy:     plan.MergeStrategy.ValueString(),
		Enabled:           plan.Enabled.ValueBoolPointer(),
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Creating pipeline", plan.Name.ValueString(), err)
		return
	}
	created := out.Msg.GetPipeline()
	// Saved from here on: record it first, so a failed read below leaves it
	// in state rather than orphaned in the workspace.
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathID, created.GetSlug())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathName, created.GetSlug())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("uid"), created.GetId())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("version"), created.GetVersion())...)
	// A workspace-api before 0.83.0 ignores enabled on create: disable it
	// with a second write there.
	if created.GetEnabled() != plan.Enabled.ValueBool() {
		upd, err := r.client.Pipelines.UpdatePipeline(ctx, connect.NewRequest(pipelineUpdateRequest(plan, created.GetId(), created.GetVersion())))
		if err != nil {
			apiError(&resp.Diagnostics, "Setting enabled on new pipeline", plan.Name.ValueString(), err)
			return
		}
		created = upd.Msg.GetPipeline()
	}
	r.saved(ctx, created.GetId(), created, plan, &resp.State, &resp.Diagnostics)
}

func (r *pipelineResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state pipelineModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	get := &pipelinev1.GetPipelineRequest{Id: state.UID.ValueString()}
	if get.Id == "" {
		get = &pipelinev1.GetPipelineRequest{Slug: state.Name.ValueString()}
	}
	out, err := r.client.Pipelines.GetPipeline(ctx, connect.NewRequest(get))
	if isNotFound(err) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		apiError(&resp.Diagnostics, "Reading pipeline", state.Name.ValueString(), err)
		return
	}
	p := out.Msg.GetPipeline()
	if p.GetArchivedAt() != "" {
		// GetPipeline by id answers for an archived pipeline too: for
		// Terraform it is gone.
		resp.State.RemoveResource(ctx)
		return
	}
	driftWarnings(&resp.Diagnostics, "pipeline", p.GetSlug(), p.GetRefusedBlobSha(), p.GetDeletionPending())
	resp.Diagnostics.Append(resp.State.Set(ctx, pipelineFromAPI(p, state))...)
}

func (r *pipelineResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan, state pipelineModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	upd := pipelineUpdateRequest(plan, state.UID.ValueString(), state.Version.ValueString())
	switch {
	case !plan.SourceCredentials.IsNull() && !plan.SourceCredentials.Equal(state.SourceCredentials):
		upd.SourceCredentials = plan.SourceCredentials.ValueString()
	case !plan.Connection.IsNull() && !plan.Connection.Equal(state.Connection):
		upd.ConnectionSlug = plan.Connection.ValueString()
	case plan.Connection.IsNull() && !state.Connection.IsNull(),
		plan.SourceCredentials.IsNull() && !state.SourceCredentials.IsNull() && plan.Connection.IsNull():
		// The configuration names no connection and no credentials any more,
		// where the last apply did: drop them. An unset value that was never
		// set leaves whatever the workspace holds.
		upd.ClearCredentials = true
	}
	out, err := r.client.Pipelines.UpdatePipeline(ctx, connect.NewRequest(upd))
	if err != nil {
		apiError(&resp.Diagnostics, "Updating pipeline", plan.Name.ValueString(), err)
		return
	}
	r.saved(ctx, state.UID.ValueString(), out.Msg.GetPipeline(), plan, &resp.State, &resp.Diagnostics)
}

func (r *pipelineResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state pipelineModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Pipelines.DeletePipeline(ctx, connect.NewRequest(&pipelinev1.DeletePipelineRequest{
		Id:              state.UID.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
	}))
	if err != nil && !isNotFound(err) {
		apiError(&resp.Diagnostics, "Deleting pipeline", state.Name.ValueString(), err)
	}
}

// pipelineUpdateRequest is the whole desired state: an update sends every
// field, so nothing is left to the workspace's "empty keeps" rules except the
// write-only credentials, which the caller decides.
func pipelineUpdateRequest(plan pipelineModel, uid, version string) *pipelinev1.UpdatePipelineRequest {
	return &pipelinev1.UpdatePipelineRequest{
		Id:               uid,
		Slug:             plan.Name.ValueString(),
		ExpectedVersion:  version,
		DisplayName:      plan.DisplayName.ValueString(),
		SourceType:       plan.SourceType.ValueString(),
		SourceConfig:     plan.SourceConfig.ValueString(),
		DatasetName:      plan.DatasetName.ValueString(),
		Schedule:         plan.Schedule.ValueString(),
		WriteDisposition: plan.WriteDisposition.ValueString(),
		MergeStrategy:    plan.MergeStrategy.ValueString(),
		Enabled:          plan.Enabled.ValueBool(),
	}
}

// saved stores a save's answer, the pipeline as the workspace now holds it.
// An answer from a workspace older than 0.85.0 that is not the stored
// pipeline (storedAnswer) is read back instead, by uid, the pipeline's id as
// the provider already knows it.
func (r *pipelineResource) saved(ctx context.Context, uid string, p *pipelinev1.Pipeline, plan pipelineModel, st interface {
	Set(context.Context, any) diag.Diagnostics
}, diags *diag.Diagnostics,
) {
	if !storedAnswer(p.GetCreatedAt()) {
		out, err := r.client.Pipelines.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: uid}))
		if err != nil {
			apiError(diags, "Reading pipeline after saving it", plan.Name.ValueString(), err)
			return
		}
		p = out.Msg.GetPipeline()
	}
	m := pipelineFromAPI(p, plan)
	// What was just written is what the configuration says.
	m.SourceCredentials = plan.SourceCredentials
	diags.Append(st.Set(ctx, m)...)
}

// pipelineFromAPI maps a read onto the model. prior supplies what the API
// never returns (the credentials) and decides null versus empty for optional
// attributes.
func pipelineFromAPI(p *pipelinev1.Pipeline, prior pipelineModel) pipelineModel {
	conn := p.GetConnectionSlug()
	if conn == "" {
		// A pipeline whose file names a connection the workspace lacks
		// ("needs connection") still names it.
		conn = p.GetUnresolvedConnection()
	}
	creds := prior.SourceCredentials
	if !creds.IsNull() && !prior.SourceCredentialsFingerprint.IsNull() &&
		prior.SourceCredentialsFingerprint.ValueString() != "" &&
		prior.SourceCredentialsFingerprint.ValueString() != p.GetSourceCredentialsFingerprint() {
		// Changed outside Terraform: forget the value, so the plan shows the
		// configuration's credentials as a change to apply again.
		creds = types.StringNull()
	}
	return pipelineModel{
		ID:                           types.StringValue(p.GetSlug()),
		Name:                         types.StringValue(p.GetSlug()),
		UID:                          types.StringValue(p.GetId()),
		DisplayName:                  types.StringValue(p.GetDisplayName()),
		SourceType:                   types.StringValue(p.GetSourceType()),
		SourceConfig:                 jsontypes.NewNormalizedValue(canonicalJSON(p.GetSourceConfig())),
		SourceCredentials:            creds,
		Connection:                   stringOrNullAlways(conn),
		DatasetName:                  types.StringValue(p.GetDatasetName()),
		Schedule:                     types.StringValue(p.GetSchedule()),
		WriteDisposition:             types.StringValue(p.GetWriteDisposition()),
		MergeStrategy:                types.StringValue(p.GetMergeStrategy()),
		Enabled:                      types.BoolValue(p.GetEnabled()),
		DltName:                      types.StringValue(p.GetDltName()),
		HasCredentials:               types.BoolValue(p.GetHasCredentials()),
		SourceCredentialsFingerprint: types.StringValue(p.GetSourceCredentialsFingerprint()),
		Version:                      types.StringValue(p.GetVersion()),
	}
}

// stringOrNullAlways maps empty to null: for references, where "none" is
// written by leaving the attribute out.
func stringOrNullAlways(v string) types.String {
	if v == "" {
		return types.StringNull()
	}
	return types.StringValue(v)
}
