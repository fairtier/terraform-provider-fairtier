package provider

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"connectrpc.com/connect"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
)

// nameRE is the rule every workspace resource name follows: a lowercase DNS
// label, fixed at create. It is the resource's file path in git and what
// other resources refer to it by.
var nameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func nameValidators() []validator.String {
	return []validator.String{stringvalidator.RegexMatches(nameRE,
		"must be a lowercase DNS label: a-z, 0-9 and '-', at most 63 characters, starting and ending with a letter or digit")}
}

// Attributes every resource shares: id (the name, as the plan decides: the
// provider's id is the name), name, uid and version.
func idAttribute() schema.StringAttribute {
	return schema.StringAttribute{
		Description:   "The resource's name; the provider's id is the name.",
		Computed:      true,
		PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
	}
}

func nameAttribute(kind string) schema.StringAttribute {
	return schema.StringAttribute{
		Description: "The " + kind + "'s name: a lowercase DNS label, unique per workspace and fixed at create. " +
			"Changing it replaces the " + kind + " (rename is delete and create). Import takes it.",
		Required:      true,
		Validators:    nameValidators(),
		PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
	}
}

func uidAttribute(kind string) schema.StringAttribute {
	return schema.StringAttribute{
		Description: "The workspace's own identifier of this " + kind + " (a UUID). Sent with every update and delete " +
			"as a precondition, so a " + kind + " deleted and recreated under the same name is never overwritten.",
		Computed:      true,
		PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
	}
}

func versionAttribute(kind string) schema.StringAttribute {
	return schema.StringAttribute{
		Description: "The " + kind + "'s version. It changes on every change made through any client; an update or " +
			"delete is made against it and refused when the " + kind + " changed since it was read.",
		Computed: true,
	}
}

func displayNameAttribute(kind string) schema.StringAttribute {
	return schema.StringAttribute{
		Description: "What the workspace console shows and renames; unique per workspace. The name when never set; " +
			"removing it from the configuration keeps the current one. Kept as written: no spaces or other " +
			"whitespace at its start or end, and not empty or whitespace only.",
		Optional:      true,
		Computed:      true,
		Validators:    []validator.String{displayNameValidator{}},
		PlanModifiers: []planmodifier.String{stringplanmodifier.UseStateForUnknown()},
	}
}

// displayNameValidator refuses a display name that is empty, starts or ends
// with whitespace, or is only whitespace, at plan time. An empty one would
// get the default (the name) and fail the apply as an inconsistent result:
// leaving display_name out is how to ask for the default. workspace-api 0.87.0 and
// later refuse it too (INVALID_ARGUMENT on display_name), with the same
// whitespace: what strings.TrimSpace removes. Older workspaces stored it as
// sent (0.85.0) or trimmed it (before 0.85.0, for workflows and connections:
// an apply that then failed as an inconsistent result), so refusing it here
// gives every workspace version the same answer, before anything is written.
type displayNameValidator struct{}

func (displayNameValidator) Description(context.Context) string {
	return "must not be empty, have leading or trailing whitespace, or be whitespace only"
}

func (v displayNameValidator) MarkdownDescription(ctx context.Context) string {
	return v.Description(ctx)
}

func (v displayNameValidator) ValidateString(ctx context.Context, req validator.StringRequest, resp *validator.StringResponse) {
	if req.ConfigValue.IsNull() || req.ConfigValue.IsUnknown() {
		return
	}
	s := req.ConfigValue.ValueString()
	trimmed := strings.TrimSpace(s)
	if s == "" {
		resp.Diagnostics.AddAttributeError(req.Path, "Invalid display name",
			"display_name is empty: write a name, or leave display_name out for the default.")
		return
	}
	if trimmed == s {
		return
	}
	if trimmed == "" {
		resp.Diagnostics.AddAttributeError(req.Path, "Invalid display name",
			fmt.Sprintf("display_name %q is only whitespace: write a name, or leave display_name out for the default.", s))
		return
	}
	resp.Diagnostics.AddAttributeError(req.Path, "Invalid display name",
		fmt.Sprintf("display_name %q starts or ends with whitespace, which the workspace refuses: write %q.", s, trimmed))
}

// scheduleValidators refuses surrounding whitespace, which the workspace
// trims: the read would differ from the plan. The cron expression itself is
// the workspace's to check.
func scheduleValidators() []validator.String {
	return []validator.String{stringvalidator.RegexMatches(regexp.MustCompile(`^(\S(.*\S)?)?$`),
		"must have no leading or trailing whitespace")}
}

// storedAnswer reports whether a save's answer is the resource as stored,
// which the provider then takes as its state. workspace-api 0.85.0 and later
// answer every save so (what a Get then reads, field for field). An older
// one answers UpdatePipeline and UpdateTransformation with created_at unset
// (and a pipeline's dlt_name too), so a zero created_at marks an answer to
// read back instead.
func storedAnswer(createdAt string) bool {
	return createdAt != "" && createdAt != "0001-01-01T00:00:00Z"
}

func clientFrom(data any, diags *diag.Diagnostics) *Client {
	if data == nil {
		return nil
	}
	c, ok := data.(*Client)
	if !ok {
		diags.AddError("Unexpected provider data", fmt.Sprintf("expected *provider.Client, got %T", data))
		return nil
	}
	return c
}

func requireClient(c *Client, diags *diag.Diagnostics) bool {
	if c == nil {
		diags.AddError("Provider not configured",
			"The fairtier provider has no url and token yet (they may depend on values known only after apply).")
		return false
	}
	return true
}

// isNotFound reports a NOT_FOUND answer: the resource is gone.
func isNotFound(err error) bool {
	return connect.CodeOf(err) == connect.CodeNotFound
}

// apiError renders a workspace-api error as a diagnostic, with the
// structured details the API attaches: field violations, the current version
// of a stale write, the dependants of a refused delete.
//
// The summary names no resource, the detail does: a summary is what a public
// CI log of the zero-diff check shows.
func apiError(diags *diag.Diagnostics, action, name string, err error) {
	diags.AddError(action+" failed", fmt.Sprintf("%s %q: %s", action, name, describeError(err)))
}

func describeError(err error) string {
	var cerr *connect.Error
	if !errors.As(err, &cerr) {
		return err.Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s: %s", cerr.Code(), cerr.Message())
	for _, d := range cerr.Details() {
		v, derr := d.Value()
		if derr != nil {
			continue
		}
		switch m := v.(type) {
		case *pipelinev1.ValidationErrors:
			for _, fv := range m.GetViolations() {
				fmt.Fprintf(&b, "\n  %s: %s", fv.GetField(), fv.GetDescription())
			}
		case *pipelinev1.VersionConflict:
			fmt.Fprintf(&b, "\nThe %s changed since it was read (now at version %s). "+
				"Run terraform plan again to see the change, then apply.", m.GetKind(), m.GetCurrentVersion())
		case *pipelinev1.InUse:
			names := make([]string, 0, len(m.GetDependants()))
			for _, dep := range m.GetDependants() {
				names = append(names, dep.GetKind()+" "+dep.GetSlug())
			}
			fmt.Fprintf(&b, "\nStill named by: %s. Remove or change those first.", strings.Join(names, ", "))
		}
	}
	return b.String()
}

// driftWarnings surfaces what the API says about the resource's file in git.
func driftWarnings(diags *diag.Diagnostics, kind, name, refusedBlob string, deletionPending bool) {
	if refusedBlob != "" {
		diags.AddWarning(fmt.Sprintf("A %s has a refused edit in git", kind),
			fmt.Sprintf("The workspace refused the last commit to the file of the %s %q (blob %s) and kept its "+
				"previous configuration, which is what this read shows. Fix or revert the file in the repository.",
				kind, name, refusedBlob))
	}
	if deletionPending {
		diags.AddWarning(fmt.Sprintf("A %s is gone from git but kept", kind),
			fmt.Sprintf("The file of the %s %q is missing from the repository and its deletion is held (several "+
				"files went missing at once, or something still names it).", kind, name))
	}
}

// importByName is the shared ImportState: the import id is the name.
func importByName(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	if !nameRE.MatchString(req.ID) {
		resp.Diagnostics.AddError("Invalid import id",
			fmt.Sprintf("Import takes the resource's name (a lowercase DNS label), got %q.", req.ID))
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathName, req.ID)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, pathID, req.ID)...)
}

var (
	pathID            = path.Root("id")
	pathName          = path.Root("name")
	pathType          = path.Root("type")
	pathGoogleGrantID = path.Root("google_grant_id")
)

func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
