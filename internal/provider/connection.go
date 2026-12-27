package provider

import (
	"context"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringdefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"

	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
)

// NewConnectionResource is the fairtier_connection resource.
func NewConnectionResource() resource.Resource { return &connectionResource{} }

type connectionResource struct{ client *Client }

type connectionModel struct {
	ID                     types.String `tfsdk:"id"`
	Name                   types.String `tfsdk:"name"`
	UID                    types.String `tfsdk:"uid"`
	Type                   types.String `tfsdk:"type"`
	DisplayName            types.String `tfsdk:"display_name"`
	GoogleGrantID          types.String `tfsdk:"google_grant_id"`
	Status                 types.String `tfsdk:"status"`
	Email                  types.String `tfsdk:"email"`
	Scopes                 types.List   `tfsdk:"scopes"`
	CredentialsFingerprint types.String `tfsdk:"credentials_fingerprint"`
	Version                types.String `tfsdk:"version"`
}

func (r *connectionResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_connection"
}

func (r *connectionResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "A workspace connection: one authorization to an external system (a Google account today) " +
			"that pipelines use by name. Its authorization comes from a person's consent in a browser, so a " +
			"connection is usually made in the workspace console and imported; creating one here needs a " +
			"one-time google_grant_id from that consent.",
		Attributes: map[string]schema.Attribute{
			"id":   idAttribute(),
			"name": nameAttribute("connection"),
			"uid":  uidAttribute("connection"),
			"type": schema.StringAttribute{
				Description:   `The connection's type: "google". Fixed at create.`,
				Optional:      true,
				Computed:      true,
				Default:       stringdefault.StaticString("google"),
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"display_name": displayNameAttribute("connection"),
			"google_grant_id": schema.StringAttribute{
				Description: "A one-time grant from the workspace's Google consent popup. Needed to create a " +
					"connection; a new value later re-authorizes it in place. Never read back.",
				Optional:  true,
				Sensitive: true,
			},
			"status": schema.StringAttribute{Computed: true},
			"email": schema.StringAttribute{
				Description: "The granting account's email, for display.",
				Computed:    true,
			},
			"scopes": schema.ListAttribute{
				Description: "What the granting consent authorized. Empty means not recorded.",
				Computed:    true,
				ElementType: types.StringType,
			},
			"credentials_fingerprint": schema.StringAttribute{
				Description: "A keyed fingerprint of the stored authorization, never the token; it changes on every " +
					"reconnect.",
				Computed: true,
			},
			"version": versionAttribute("connection"),
		},
	}
}

func (r *connectionResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	r.client = clientFrom(req.ProviderData, &resp.Diagnostics)
}

func (r *connectionResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	importByName(ctx, req, resp)
}

func (r *connectionResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan connectionModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if plan.Type.ValueString() != "google" {
		resp.Diagnostics.AddAttributeError(pathType, "Unsupported connection type",
			`Only "google" connections exist today.`)
		return
	}
	if plan.GoogleGrantID.ValueString() == "" {
		resp.Diagnostics.AddAttributeError(pathGoogleGrantID, "A connection needs an authorization",
			"Creating a google connection takes a one-time google_grant_id from the workspace's consent popup. "+
				"Connect the account in the workspace console instead and import it by name.")
		return
	}
	out, err := r.client.Connections.CreateConnection(ctx, connect.NewRequest(&connectionv1.CreateConnectionRequest{
		Slug:        plan.Name.ValueString(),
		DisplayName: plan.DisplayName.ValueString(),
		Source:      &connectionv1.CreateConnectionRequest_GoogleGrantId{GoogleGrantId: plan.GoogleGrantID.ValueString()},
	}))
	if err != nil {
		apiError(&resp.Diagnostics, "Creating connection "+plan.Name.ValueString(), err)
		return
	}
	m, diags := connectionFromAPI(ctx, out.Msg.GetConnection(), plan.GoogleGrantID)
	resp.Diagnostics.Append(diags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, m)...)
}

func (r *connectionResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state connectionModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	get := &connectionv1.GetConnectionRequest{Id: state.UID.ValueString()}
	if get.Id == "" {
		get = &connectionv1.GetConnectionRequest{Slug: state.Name.ValueString()}
	}
	out, err := r.client.Connections.GetConnection(ctx, connect.NewRequest(get))
	if isNotFound(err) {
		resp.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		apiError(&resp.Diagnostics, "Reading connection "+state.Name.ValueString(), err)
		return
	}
	m, diags := connectionFromAPI(ctx, out.Msg.GetConnection(), state.GoogleGrantID)
	resp.Diagnostics.Append(diags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, m)...)
}

func (r *connectionResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var plan, state connectionModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	upd := &connectionv1.UpdateConnectionRequest{
		Id:              state.UID.ValueString(),
		Slug:            state.Name.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
		DisplayName:     plan.DisplayName.ValueString(),
	}
	// A grant is one-time: send it only when it is new, which re-authorizes
	// the connection. Removing it from the configuration changes nothing.
	if g := plan.GoogleGrantID.ValueString(); g != "" && g != state.GoogleGrantID.ValueString() {
		upd.Source = &connectionv1.UpdateConnectionRequest_GoogleGrantId{GoogleGrantId: g}
	}
	out, err := r.client.Connections.UpdateConnection(ctx, connect.NewRequest(upd))
	if err != nil {
		apiError(&resp.Diagnostics, "Updating connection "+plan.Name.ValueString(), err)
		return
	}
	m, diags := connectionFromAPI(ctx, out.Msg.GetConnection(), plan.GoogleGrantID)
	resp.Diagnostics.Append(diags...)
	resp.Diagnostics.Append(resp.State.Set(ctx, m)...)
}

func (r *connectionResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	if !requireClient(r.client, &resp.Diagnostics) {
		return
	}
	var state connectionModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	_, err := r.client.Connections.DeleteConnection(ctx, connect.NewRequest(&connectionv1.DeleteConnectionRequest{
		Id:              state.UID.ValueString(),
		ExpectedVersion: state.Version.ValueString(),
	}))
	if err != nil && !isNotFound(err) {
		apiError(&resp.Diagnostics, "Deleting connection "+state.Name.ValueString(), err)
	}
}

func connectionFromAPI(ctx context.Context, c *connectionv1.Connection, grant types.String) (connectionModel, diag.Diagnostics) {
	scopes, diags := types.ListValueFrom(ctx, types.StringType, nonNil(c.GetScopes()))
	return connectionModel{
		ID:                     types.StringValue(c.GetSlug()),
		Name:                   types.StringValue(c.GetSlug()),
		UID:                    types.StringValue(c.GetId()),
		Type:                   types.StringValue(c.GetType()),
		DisplayName:            types.StringValue(c.GetDisplayName()),
		GoogleGrantID:          grant,
		Status:                 types.StringValue(c.GetStatus()),
		Email:                  types.StringValue(c.GetEmail()),
		Scopes:                 scopes,
		CredentialsFingerprint: types.StringValue(c.GetCredentialsFingerprint()),
		Version:                types.StringValue(c.GetVersion()),
	}, diags
}
