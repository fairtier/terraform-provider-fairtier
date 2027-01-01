// Package provider implements the fairtier Terraform provider: the resources of
// one FairTier workspace, driven through the workspace's own ConnectRPC API.
package provider

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/provider/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"

	"github.com/fairtier/workspace-api/proto/connection/v1/connectionv1connect"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	"github.com/fairtier/workspace-api/proto/transformation/v1/transformationv1connect"
	"github.com/fairtier/workspace-api/proto/workflow/v1/workflowv1connect"
)

// Environment variables the provider configuration falls back to.
const (
	EnvURL   = "FAIRTIER_URL"
	EnvToken = "FAIRTIER_TOKEN"
)

// Client holds the workspace-api clients every resource uses.
type Client struct {
	Pipelines       pipelinev1connect.PipelineServiceClient
	Transformations transformationv1connect.TransformationServiceClient
	Workflows       workflowv1connect.WorkflowServiceClient
	Connections     connectionv1connect.ConnectionServiceClient
}

// NewClient builds the clients for the workspace-api at baseURL, sending
// token as a bearer token on every call.
func NewClient(baseURL, token, userAgent string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	baseURL = strings.TrimRight(baseURL, "/")
	opts := connect.WithInterceptors(authInterceptor(token, userAgent))
	return &Client{
		Pipelines:       pipelinev1connect.NewPipelineServiceClient(httpClient, baseURL, opts),
		Transformations: transformationv1connect.NewTransformationServiceClient(httpClient, baseURL, opts),
		Workflows:       workflowv1connect.NewWorkflowServiceClient(httpClient, baseURL, opts),
		Connections:     connectionv1connect.NewConnectionServiceClient(httpClient, baseURL, opts),
	}
}

func authInterceptor(token, userAgent string) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			req.Header().Set("Authorization", "Bearer "+token)
			req.Header().Set("User-Agent", userAgent)
			return next(ctx, req)
		}
	}
}

// New returns the provider factory for the given build version.
func New(version string) func() provider.Provider {
	return func() provider.Provider {
		return &fairtierProvider{version: version}
	}
}

type fairtierProvider struct {
	version string
}

type providerModel struct {
	URL   types.String `tfsdk:"url"`
	Token types.String `tfsdk:"token"`
}

func (p *fairtierProvider) Metadata(_ context.Context, _ provider.MetadataRequest, resp *provider.MetadataResponse) {
	resp.TypeName = "fairtier"
	resp.Version = p.version
}

func (p *fairtierProvider) Schema(_ context.Context, _ provider.SchemaRequest, resp *provider.SchemaResponse) {
	resp.Schema = schema.Schema{
		Description: "Manages the pipelines, transformations, workflows and connections of one FairTier workspace " +
			"through its workspace-api. Talks to nothing else.",
		Attributes: map[string]schema.Attribute{
			"url": schema.StringAttribute{
				Description: "Base URL of the workspace's API (workspace-api), e.g. https://api.workspace.example.com. " +
					"Falls back to the " + EnvURL + " environment variable.",
				Optional: true,
			},
			"token": schema.StringAttribute{
				Description: "A workspace access token (ftw_...) with the workspace:manage scope, or with " +
					"workspace:inspect (workspace-api 0.109.0 and later; narrowed to what a plan reads in 0.111.0) for a run that only plans, refreshes or imports. " +
					"Falls back to the " + EnvToken + " environment variable. A workspace administrator mints it in the " +
					"workspace console; the provider cannot.",
				Optional:  true,
				Sensitive: true,
			},
		},
	}
}

func (p *fairtierProvider) Configure(ctx context.Context, req provider.ConfigureRequest, resp *provider.ConfigureResponse) {
	var cfg providerModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &cfg)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if cfg.URL.IsUnknown() || cfg.Token.IsUnknown() {
		// Values known only after apply: resources get no client and say so.
		return
	}
	baseURL := cfg.URL.ValueString()
	if baseURL == "" {
		baseURL = os.Getenv(EnvURL)
	}
	token := cfg.Token.ValueString()
	if token == "" {
		token = os.Getenv(EnvToken)
	}
	if baseURL == "" {
		resp.Diagnostics.AddAttributeError(path.Root("url"), "Missing workspace API URL",
			"Set url in the provider block or the "+EnvURL+" environment variable.")
	} else if u, err := url.Parse(baseURL); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		resp.Diagnostics.AddAttributeError(path.Root("url"), "Invalid workspace API URL",
			"url must be an absolute http(s) URL, e.g. https://api.workspace.example.com.")
	}
	if token == "" {
		resp.Diagnostics.AddAttributeError(path.Root("token"), "Missing workspace access token",
			"Set token in the provider block or the "+EnvToken+" environment variable: a workspace access token "+
				"with the workspace:manage scope (or workspace:inspect, to plan only).")
	}
	if resp.Diagnostics.HasError() {
		return
	}
	client := NewClient(baseURL, token, "terraform-provider-fairtier/"+p.version, nil)
	resp.ResourceData = client
	resp.DataSourceData = client
}

func (p *fairtierProvider) Resources(_ context.Context) []func() resource.Resource {
	return []func() resource.Resource{
		NewPipelineResource,
		NewTransformationResource,
		NewWorkflowResource,
		NewConnectionResource,
	}
}

func (p *fairtierProvider) DataSources(_ context.Context) []func() datasource.DataSource {
	return nil
}
