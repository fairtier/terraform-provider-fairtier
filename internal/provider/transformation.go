package provider

import (
	"context"
	"regexp"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework-validators/listvalidator"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/booldefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/listdefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringdefault"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"

	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
)

// NewTransformationResource is the fairtier_transformation resource.
func NewTransformationResource() resource.Resource { return &transformationResource{} }

type transformationResource struct{ client *Client }

type transformationModel struct {
	ID                        types.String `tfsdk:"id"`
	Name                      types.String `tfsdk:"name"`
	UID                       types.String `tfsdk:"uid"`
	DisplayName               types.String `tfsdk:"display_name"`
	RepoURL                   types.String `tfsdk:"repo_url"`
	RepoRef                   types.String `tfsdk:"repo_ref"`
	GitCredentials            types.String `tfsdk:"git_credentials"`
	Schedule                  types.String `tfsdk:"schedule"`
	TriggerAfterPipeline      types.String `tfsdk:"trigger_after_pipeline"`
	DbtSelector               types.String `tfsdk:"dbt_selector"`
	Schemas                   types.List   `tfsdk:"schemas"`
	Enabled                   types.Bool   `tfsdk:"enabled"`
	HasGitCredentials         types.Bool   `tfsdk:"has_git_credentials"`
	GitCredentialsFingerprint types.String `tfsdk:"git_credentials_fingerprint"`
	Version                   types.String `tfsdk:"version"`
}

// schemaNameRE is what the workspace keeps a schema name as: it lowercases
// and de-duplicates, so anything else would read back differently.
var schemaNameRE = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

func (r *transformationResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_transformation"
}

func (r *transformationResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "A transformation: which dbt project to run (the workspace's own transformations repository, " +
			"or a connected one), and when. Kept as transformations/<name>.yaml. The dbt project's files are not " +
			"part of this resource.",
		Attributes: map[string]schema.Attribute{
			"id":           idAttribute(),
			"name":         nameAttribute("transformation"),
			"uid":          uidAttribute("transformation"),
			"display_name": displayNameAttribute("transformation"),
			"repo_url": schema.StringAttribute{
				Description: "HTTPS clone URL of a connected dbt project repository; empty for the workspace's own.",
				Optional:    true, Computed: true, Default: stringdefault.StaticString(""),
			},
			"repo_ref": schema.StringAttribute{
				Description: "Branch or tag to run.",
				Optional:    true, Computed: true, Default: stringdefault.StaticString("main"),
				Validators: []validator.String{stringvalidator.LengthAtLeast(1)},
			},
			"git_credentials": schema.StringAttribute{
				Description: "Deploy credentials for a connected repository as JSON ({\"username\": ..., \"token\": ...}). " +
					"Write-only on the workspace, kept in state as given (sensitive); unset leaves what the " +
					"workspace holds, removing them from a configuration that set them drops them.",
				Optional:  true,
				Sensitive: true,
			},
			"schedule": schema.StringAttribute{
				Description: "A five-field cron expression (UTC), or empty for no schedule.",
				Optional:    true, Computed: true, Default: stringdefault.StaticString(""),
				Validators: scheduleValidators(),
			},
			"trigger_after_pipeline": schema.StringAttribute{
				Description: "The name of a pipeline after whose successful run this transformation runs.",
				Optional:    true,
				Validators:  nameValidators(),
			},
			"dbt_selector": schema.StringAttribute{
				Description: "A dbt node selector passed as --select, e.g. tag:daily.",
				Optional:    true, Computed: true, Default: stringdefault.StaticString(""),
			},
			"schemas": schema.ListAttribute{
				Description: "The catalog namespaces this transformation's models are written to; only these may be " +
					"written by dbt. Lowercase letters, digits and underscores (not starting with a digit), each once; \"main\" can't be used.",
				ElementType: types.StringType,
				Optional:    true, Computed: true,
				Default: listdefault.StaticValue(types.ListValueMust(types.StringType, []attr.Value{})),
				Validators: []validator.List{
					listvalidator.UniqueValues(),
					listvalidator.ValueStringsAre(
						stringvalidator.RegexMatches(schemaNameRE, "must be lowercase letters, digits and underscores, not starting with a digit"),
						stringvalidator.NoneOf("main"),
					),
				},
			},
			"enabled": schema.BoolAttribute{
				Optional: true, Computed: true, Default: booldefault.StaticBool(true),
			},
			"has_git_credentials": schema.BoolAttribute{Computed: true},
			"git_credentials_fingerprint": schema.StringAttribute{
				Description: "A keyed fingerprint of the stored git credentials, never the credentials.",
				Computed:    true,
			},
			"version": versionAttribute("transformation"),
		},
	}
}

func (r *transformationResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	r.client = clientFrom(req.ProviderData, &resp.Diagnostics)
}

func (r *transformationResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	importByName(ctx, req, resp)
}

func listStrings(ctx context.Context, l types.List, diags *diag.Diagnostics) []string {
	out := []string{}
	if l.IsNull() || l.IsUnknown() {
		return out
	}
	diags.Append(l.ElementsAs(ctx, &out, false)...)
	return out
}

func (r *transformationResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan transformationModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	schemas := listStrings(ctx, plan.Schemas, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	out, err := r.client.Transformations.CreateTransformation(ctx, connect.NewRequest(&transformationv1.CreateTransformationRequest{
		Slug:                     plan.Name.ValueString(),
		DisplayName:              plan.DisplayName.ValueString(),
		RepoUrl:                  plan.RepoURL.ValueString(),
		RepoRef:                  plan.RepoRef.ValueString(),
		GitCredentials:           plan.GitCredentials.ValueString(),
		Schedule:                 plan.Schedule.ValueString(),
		TriggerAfterPipelineSlug: plan.TriggerAfterPipeline.ValueString(),
		DbtSelector:              plan.DbtSelector.ValueString(),
		Schemas:                  schemas,
		Enabled:                  plan.Enabled.ValueBoolPointer(),
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Creating transformation", plan.Name.ValueString(), err)
		return
	}
	created := out.Msg.GetTransformation()
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathID, created.GetSlug())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathName, created.GetSlug())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("uid"), created.GetId())...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("version"), created.GetVersion())...)
	// A workspace-api before 0.83.0 ignores enabled on create: disable it
	// with a second write there.
	if created.GetEnabled() != plan.Enabled.ValueBool() {
		upd, err := r.client.Transformations.UpdateTransformation(ctx, connect.NewRequest(transformationUpdateRequest(plan, schemas, created.GetId(), created.GetVersion())))
		if err != nil {
			apiError(&resp.Diagnostics, "Setting enabled on new transformation", plan.Name.ValueString(), err)
			return
		}
		created = upd.Msg.GetTransformation()
	}
	r.saved(ctx, created.GetId(), created, plan, &resp.State, &resp.Diagnostics)
}

func (r *transformationResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state transformationModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	get := &transformationv1.GetTransformationRequest{Id: state.UID.ValueString()}
	if get.Id == "" {
		get = &transformationv1.GetTransformationRequest{Slug: state.Name.ValueString()}
	}
	out, err := r.client.Transformations.GetTransformation(ctx, connect.NewRequest(get))
	if isNotFound(err) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		apiError(&resp.Diagnostics, "Reading transformation", state.Name.ValueString(), err)
		return
	}
	t := out.Msg.GetTransformation()
	driftWarnings(&resp.Diagnostics, "transformation", t.GetSlug(), t.GetRefusedBlobSha(), t.GetDeletionPending())
	m, diags := transformationFromAPI(ctx, t, state)
	resp.Diagnostics.Append(diags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, m)...)
}

func (r *transformationResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan, state transformationModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	schemas := listStrings(ctx, plan.Schemas, &resp.Diagnostics)
	if resp.Diagnostics.HasError() {
		return
	}
	upd := transformationUpdateRequest(plan, schemas, state.UID.ValueString(), state.Version.ValueString())
	switch {
	case !plan.GitCredentials.IsNull() &&
		(!plan.GitCredentials.Equal(state.GitCredentials) || !plan.RepoURL.Equal(state.RepoURL)):
		// Sent again with a new repo_url too: the workspace refuses to keep
		// stored credentials for another repository.
		upd.GitCredentials = plan.GitCredentials.ValueString()
	case plan.GitCredentials.IsNull() && !state.GitCredentials.IsNull():
		upd.ClearGitCredentials = true
	}
	out, err := r.client.Transformations.UpdateTransformation(ctx, connect.NewRequest(upd))
	if err != nil {
		apiError(&resp.Diagnostics, "Updating transformation", plan.Name.ValueString(), err)
		return
	}
	r.saved(ctx, state.UID.ValueString(), out.Msg.GetTransformation(), plan, &resp.State, &resp.Diagnostics)
}

func (r *transformationResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state transformationModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Transformations.DeleteTransformation(ctx, connect.NewRequest(&transformationv1.DeleteTransformationRequest{
		Id:              state.UID.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
	}))
	if err != nil && !isNotFound(err) {
		apiError(&resp.Diagnostics, "Deleting transformation", state.Name.ValueString(), err)
	}
}

func transformationUpdateRequest(plan transformationModel, schemas []string, uid, version string) *transformationv1.UpdateTransformationRequest {
	return &transformationv1.UpdateTransformationRequest{
		Id:                       uid,
		Slug:                     plan.Name.ValueString(),
		ExpectedVersion:          version,
		DisplayName:              plan.DisplayName.ValueString(),
		RepoUrl:                  plan.RepoURL.ValueString(),
		RepoRef:                  plan.RepoRef.ValueString(),
		Schedule:                 plan.Schedule.ValueString(),
		TriggerAfterPipelineSlug: plan.TriggerAfterPipeline.ValueString(),
		DbtSelector:              plan.DbtSelector.ValueString(),
		Enabled:                  plan.Enabled.ValueBool(),
		// Always sent: an unset list would keep the stored one.
		Schemas: &transformationv1.SchemaList{Names: schemas},
	}
}

// saved stores a save's answer, the transformation as the workspace now
// holds it. An answer from a workspace older than 0.85.0 that is not the
// stored transformation (storedAnswer) is read back instead, by uid.
func (r *transformationResource) saved(ctx context.Context, uid string, t *transformationv1.Transformation, plan transformationModel, st interface {
	Set(context.Context, any) diag.Diagnostics
}, diags *diag.Diagnostics,
) {
	if !storedAnswer(t.GetCreatedAt()) {
		out, err := r.client.Transformations.GetTransformation(ctx, connect.NewRequest(&transformationv1.GetTransformationRequest{Id: uid}))
		if err != nil {
			apiError(diags, "Reading transformation after saving it", plan.Name.ValueString(), err)
			return
		}
		t = out.Msg.GetTransformation()
	}
	m, d := transformationFromAPI(ctx, t, plan)
	diags.Append(d...)
	m.GitCredentials = plan.GitCredentials
	diags.Append(st.Set(ctx, m)...)
}

func transformationFromAPI(ctx context.Context, t *transformationv1.Transformation, prior transformationModel) (transformationModel, diag.Diagnostics) {
	schemas, diags := types.ListValueFrom(ctx, types.StringType, nonNil(t.GetSchemas()))
	creds := prior.GitCredentials
	if !creds.IsNull() && !prior.GitCredentialsFingerprint.IsNull() &&
		prior.GitCredentialsFingerprint.ValueString() != "" &&
		prior.GitCredentialsFingerprint.ValueString() != t.GetGitCredentialsFingerprint() {
		creds = types.StringNull()
	}
	return transformationModel{
		ID:                        types.StringValue(t.GetSlug()),
		Name:                      types.StringValue(t.GetSlug()),
		UID:                       types.StringValue(t.GetId()),
		DisplayName:               types.StringValue(t.GetDisplayName()),
		RepoURL:                   types.StringValue(t.GetRepoUrl()),
		RepoRef:                   types.StringValue(t.GetRepoRef()),
		GitCredentials:            creds,
		Schedule:                  types.StringValue(t.GetSchedule()),
		TriggerAfterPipeline:      stringOrNullAlways(t.GetTriggerAfterPipelineSlug()),
		DbtSelector:               types.StringValue(t.GetDbtSelector()),
		Schemas:                   schemas,
		Enabled:                   types.BoolValue(t.GetEnabled()),
		HasGitCredentials:         types.BoolValue(t.GetHasGitCredentials()),
		GitCredentialsFingerprint: types.StringValue(t.GetGitCredentialsFingerprint()),
		Version:                   types.StringValue(t.GetVersion()),
	}, diags
}
