// Package fakeserver is an in-memory stand-in for the four workspace-api
// services the provider drives. It copies the real service's rules that
// matter to a declarative client, so the unit tests catch a provider that
// relies on anything else:
//
//   - every resource has a version, moved by every change; updates and
//     deletes require expected_version and refuse a stale one with ABORTED
//     and a pipeline.v1.VersionConflict detail;
//   - names (slugs) are DNS labels, unique among live resources, fixed at
//     create; source_type and a connection's type are fixed;
//   - source_config is stored re-encoded (as Postgres JSONB does), so only a
//     semantic comparison sees it unchanged;
//   - CreatePipeline and CreateTransformation create enabled unless the
//     request's optional enabled is false;
//   - every save answers with the resource as stored, what a Get then
//     answers (workspace-api 0.85.0 and later); with Legacy set, as an older
//     workspace: UpdatePipeline answers without dlt_name and created_at,
//     UpdateTransformation without created_at, CreatePipeline with the
//     request's source_config as sent, and an update stores an empty
//     write_disposition empty, a workflow's display name trimmed;
//   - a sql_database config without "backend" gets "pyarrow" on create, and
//     keeps the stored backend on an update that leaves it out;
//   - stored git credentials are not kept across a change of repo_url;
//   - a write_disposition left empty is stored as "append", a repo_ref left
//     empty as "main"; display names are kept as sent; schemas are trimmed,
//     lowercased and de-duplicated in order;
//   - a workflow step's retries, retry_delay_seconds and on_failure left
//     absent keep the stored step's of the same target (0, 0 and "stop" for
//     a new step), and every answer sets all three; with Legacy set, as a
//     workspace before 0.93.0, they are ignored and never answered;
//   - deleting a pipeline archives it: GetPipeline by id still answers, with
//     archived_at set, by slug it does not;
//   - a delete that would leave a dangling reference is refused with
//     FAILED_PRECONDITION and a pipeline.v1.InUse detail;
//   - with InspectToken set, that bearer is a workspace:inspect token
//     as workspace-api allows one (its inspectscope package, at the
//     version go.mod pins): admitted on Get and List of pipelines,
//     transformations, workflows and connections, refused with
//     PERMISSION_DENIED on everything else (run reads, versions,
//     dependants, writes).
//
// It is not a model of everything: no git mirror, no runs, no worker.
package fakeserver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/inspectscope"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	"github.com/fairtier/workspace-api/proto/connection/v1/connectionv1connect"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/proto/pipeline/v1/pipelinev1connect"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	"github.com/fairtier/workspace-api/proto/transformation/v1/transformationv1connect"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/proto/workflow/v1/workflowv1connect"
	"google.golang.org/protobuf/proto"
)

var slugRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Server is the fake workspace. Its zero value is not usable; call New.
type Server struct {
	token string

	// Legacy makes the fake answer as a workspace-api older than 0.85.0
	// does, and so older than 0.93.0 too: saves as the package comment
	// says, and workflow steps without a failure policy. Set it before
	// serving.
	Legacy bool

	// InspectToken, when set, is a second bearer the fake accepts, as a
	// workspace:inspect token: on reads only (see the package comment).
	// Set it before the first request.
	InspectToken string

	mu              sync.Mutex
	seq             int64
	ids             int64
	pipelines       []*pipelineRow
	transformations []*transformationRow
	workflows       []*workflowv1.Workflow
	connections     []*connectionv1.Connection
}

type pipelineRow struct {
	p     *pipelinev1.Pipeline
	creds string
}

type transformationRow struct {
	t     *transformationv1.Transformation
	creds string
}

// New returns a fake workspace that accepts only token.
func New(token string) *Server { return &Server{token: token} }

// Handler serves the four services, checking the bearer token.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	opts := connect.WithInterceptors(s.authInterceptor())
	mux.Handle(pipelinev1connect.NewPipelineServiceHandler(&pipelines{s: s}, opts))
	mux.Handle(transformationv1connect.NewTransformationServiceHandler(&transformations{s: s}, opts))
	mux.Handle(workflowv1connect.NewWorkflowServiceHandler(&workflows{s: s}, opts))
	mux.Handle(connectionv1connect.NewConnectionServiceHandler(&connections{s: s}, opts))
	return mux
}

func (s *Server) authInterceptor() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			switch req.Header().Get("Authorization") {
			case "Bearer " + s.token:
			case "Bearer " + s.InspectToken:
				if s.InspectToken == "" {
					return nil, connect.NewError(connect.CodeUnauthenticated, fmt.Errorf("invalid token"))
				}
				if !isRead(req.Spec().Procedure) {
					return nil, connect.NewError(connect.CodePermissionDenied,
						fmt.Errorf("a workspace:inspect token only reads; this call needs a workspace:manage token"))
				}
			default:
				return nil, connect.NewError(connect.CodeUnauthenticated, fmt.Errorf("invalid token"))
			}
			return next(ctx, req)
		}
	}
}

// isRead reports whether an inspect token may call the procedure: the
// allowlist workspace-api enforces, from the module at the version go.mod
// pins, so the fake cannot drift from it. Of it the fake serves the Get and
// List of its four services; the rest (warehouses, the catalog) it does not
// mount, so those answer HTTP 404 (unimplemented) whatever the token.
func isRead(procedure string) bool { return inspectscope.Allows(procedure) }

func (s *Server) nextVersion() string {
	s.seq++
	return strconv.FormatInt(s.seq, 10)
}

func (s *Server) newID() string {
	s.ids++
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", s.ids)
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }

func fingerprint(kind, v string) string {
	if v == "" {
		return ""
	}
	h := sha256.Sum256([]byte(kind + "\x00" + v))
	return hex.EncodeToString(h[:16])
}

func invalid(field, msg string) error {
	err := connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("%s: %s", field, msg))
	if d, derr := connect.NewErrorDetail(&pipelinev1.ValidationErrors{
		Violations: []*pipelinev1.FieldViolation{{Field: field, Description: msg}},
	}); derr == nil {
		err.AddDetail(d)
	}
	return err
}

func notFound(kind string) error {
	return connect.NewError(connect.CodeNotFound, fmt.Errorf("%s not found", kind))
}

func checkVersion(kind, expected, current string) error {
	if expected == "" {
		return invalid("expected_version", "required")
	}
	if expected != current {
		err := connect.NewError(connect.CodeAborted, fmt.Errorf("%s changed since it was read", kind))
		if d, derr := connect.NewErrorDetail(&pipelinev1.VersionConflict{CurrentVersion: current, Kind: kind}); derr == nil {
			err.AddDetail(d)
		}
		return err
	}
	return nil
}

func inUse(kind string, deps []*pipelinev1.Dependant) error {
	err := connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("%s is still in use", kind))
	if d, derr := connect.NewErrorDetail(&pipelinev1.InUse{Dependants: deps}); derr == nil {
		err.AddDetail(d)
	}
	return err
}

// jsonb re-encodes a JSON document the way Postgres JSONB gives it back:
// same value, different text.
func jsonb(v string) (string, error) {
	if strings.TrimSpace(v) == "" {
		v = "{}"
	}
	var x any
	if err := json.Unmarshal([]byte(v), &x); err != nil {
		return "", err
	}
	b, err := json.Marshal(x)
	if err != nil {
		return "", err
	}
	return strings.NewReplacer(`":`, `": `, `,"`, `, "`).Replace(string(b)), nil
}

// sqlBackend applies the real service's sql_database backend rules to a
// config: on create a missing backend becomes "pyarrow", on update the
// stored one is kept (stored is the stored config, "" on create).
func sqlBackend(sourceType, config, stored string) (string, error) {
	if sourceType != "sql_database" {
		return config, nil
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(config), &m); err != nil {
		return "", err
	}
	if _, ok := m["backend"]; ok {
		return config, nil
	}
	if stored == "" {
		m["backend"] = "pyarrow"
	} else {
		var old map[string]any
		if err := json.Unmarshal([]byte(stored), &old); err != nil {
			return "", err
		}
		b, ok := old["backend"]
		if !ok {
			return config, nil
		}
		m["backend"] = b
	}
	out, err := json.Marshal(m)
	return string(out), err
}

func validSlug(field, slug string) error {
	if !slugRE.MatchString(slug) {
		return invalid(field, "must be a lowercase DNS label")
	}
	return nil
}

func defaultStr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func trimSchedule(v string) string { return strings.Trim(v, " \t") }

// workflowDisplayName is a workflow's display name as stored: as sent, or
// trimmed by an older workspace.
func (s *Server) workflowDisplayName(v string) string {
	if s.Legacy {
		return strings.TrimSpace(v)
	}
	return v
}

// --- lookups (callers hold s.mu) ---

func (s *Server) livePipelineBySlug(slug string) *pipelineRow {
	for _, r := range s.pipelines {
		if r.p.GetSlug() == slug && r.p.GetArchivedAt() == "" {
			return r
		}
	}
	return nil
}

func (s *Server) pipelineByID(id string) *pipelineRow {
	for _, r := range s.pipelines {
		if r.p.GetId() == id {
			return r
		}
	}
	return nil
}

func (s *Server) transformationBy(id, slug string) *transformationRow {
	for _, r := range s.transformations {
		if (id != "" && r.t.GetId() == id) || (id == "" && r.t.GetSlug() == slug) {
			return r
		}
	}
	return nil
}

func (s *Server) workflowBy(id, slug string) *workflowv1.Workflow {
	for _, w := range s.workflows {
		if (id != "" && w.GetId() == id) || (id == "" && w.GetSlug() == slug) {
			return w
		}
	}
	return nil
}

func (s *Server) connectionBy(id, slug string) *connectionv1.Connection {
	for _, c := range s.connections {
		if (id != "" && c.GetId() == id) || (id == "" && c.GetSlug() == slug) {
			return c
		}
	}
	return nil
}

// --- pipelines ---

type pipelines struct {
	pipelinev1connect.UnimplementedPipelineServiceHandler
	s *Server
}

func clonePipeline(p *pipelinev1.Pipeline) *pipelinev1.Pipeline {
	return proto.Clone(p).(*pipelinev1.Pipeline)
}

func (h *pipelines) CreatePipeline(_ context.Context, req *connect.Request[pipelinev1.CreatePipelineRequest]) (*connect.Response[pipelinev1.CreatePipelineResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validSlug("slug", m.GetSlug()); err != nil {
		return nil, err
	}
	if s.livePipelineBySlug(m.GetSlug()) != nil {
		return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Errorf("pipeline %q exists", m.GetSlug()))
	}
	if m.GetDatasetName() == "" {
		return nil, invalid("dataset_name", "required")
	}
	if m.GetSourceType() == "" {
		return nil, invalid("source_type", "required")
	}
	cfg, err := jsonb(m.GetSourceConfig())
	if err == nil {
		cfg, err = sqlBackend(m.GetSourceType(), cfg, "")
	}
	if err == nil {
		cfg, err = jsonb(cfg)
	}
	if err != nil {
		return nil, invalid("source_config", "not JSON")
	}
	row := &pipelineRow{p: &pipelinev1.Pipeline{
		Id:               s.newID(),
		CustomerSlug:     "acme",
		Slug:             m.GetSlug(),
		DisplayName:      defaultStr(m.GetDisplayName(), defaultStr(m.GetName(), m.GetSlug())),
		SourceType:       m.GetSourceType(),
		SourceConfig:     cfg,
		DatasetName:      m.GetDatasetName(),
		Schedule:         trimSchedule(m.GetSchedule()),
		WriteDisposition: defaultStr(m.GetWriteDisposition(), "append"),
		MergeStrategy:    m.GetMergeStrategy(),
		Enabled:          m.Enabled == nil || m.GetEnabled(),
		CreatedAt:        now(),
		DltName:          m.GetSlug() + "-" + strconv.FormatInt(s.ids, 10),
	}}
	row.p.Name = row.p.GetDisplayName()
	if err := s.setPipelineCredentials(row, m.GetSourceCredentials(), m.GetConnectionSlug(), false); err != nil {
		return nil, err
	}
	row.p.Version = s.nextVersion()
	s.pipelines = append(s.pipelines, row)
	answer := clonePipeline(row.p)
	if sent, err := jsonb(m.GetSourceConfig()); s.Legacy && err == nil && sent == row.p.GetSourceConfig() {
		answer.SourceConfig = m.GetSourceConfig() // the request's, as sent
	}
	return connect.NewResponse(&pipelinev1.CreatePipelineResponse{Pipeline: answer}), nil
}

// setPipelineCredentials applies the credentials rules: a connection by slug
// or credentials of the pipeline's own, never both; empty keeps.
func (s *Server) setPipelineCredentials(row *pipelineRow, creds, connSlug string, clear bool) error {
	if (creds != "" || connSlug != "") && clear {
		return invalid("clear_credentials", "not with credentials or a connection")
	}
	if creds != "" && connSlug != "" {
		return invalid("connection_slug", "not with source_credentials")
	}
	switch {
	case clear:
		row.creds = ""
		row.p.ConnectionId, row.p.ConnectionSlug = "", ""
	case connSlug != "":
		c := s.connectionBy("", connSlug)
		if c == nil {
			return invalid("connection_slug", "no connection "+connSlug)
		}
		row.creds = `{"oauth":{"connection_id":"` + c.GetId() + `"}}`
		row.p.ConnectionId, row.p.ConnectionSlug = c.GetId(), c.GetSlug()
	case creds != "":
		row.creds = creds
		row.p.ConnectionId, row.p.ConnectionSlug = "", ""
	}
	row.p.HasCredentials = row.creds != ""
	row.p.SourceCredentialsFingerprint = fingerprint("pipeline", row.creds)
	return nil
}

func (h *pipelines) ListPipelines(_ context.Context, req *connect.Request[pipelinev1.ListPipelinesRequest]) (*connect.Response[pipelinev1.ListPipelinesResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &pipelinev1.ListPipelinesResponse{}
	for _, r := range s.pipelines {
		if (r.p.GetArchivedAt() != "") != req.Msg.GetArchived() {
			continue
		}
		p := clonePipeline(r.p)
		// A list reads no credentials.
		p.HasCredentials, p.SourceCredentialsFingerprint = false, ""
		out.Pipelines = append(out.Pipelines, p)
	}
	return connect.NewResponse(out), nil
}

func (h *pipelines) GetPipeline(_ context.Context, req *connect.Request[pipelinev1.GetPipelineRequest]) (*connect.Response[pipelinev1.GetPipelineResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	var row *pipelineRow
	if id := req.Msg.GetId(); id != "" {
		row = s.pipelineByID(id) // archived ones too, as the real service
	} else {
		row = s.livePipelineBySlug(req.Msg.GetSlug())
	}
	if row == nil {
		return nil, notFound("pipeline")
	}
	return connect.NewResponse(&pipelinev1.GetPipelineResponse{
		Pipeline: clonePipeline(row.p), ConnectionId: row.p.GetConnectionId(), HasCredentials: row.p.GetHasCredentials(),
	}), nil
}

func (h *pipelines) UpdatePipeline(_ context.Context, req *connect.Request[pipelinev1.UpdatePipelineRequest]) (*connect.Response[pipelinev1.UpdatePipelineResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.pipelineByID(m.GetId())
	if row == nil || row.p.GetArchivedAt() != "" {
		return nil, notFound("pipeline")
	}
	if m.GetSlug() != "" && m.GetSlug() != row.p.GetSlug() {
		return nil, invalid("slug", "cannot change")
	}
	if m.GetSourceType() != "" && m.GetSourceType() != row.p.GetSourceType() {
		return nil, invalid("source_type", "fixed at create")
	}
	if err := checkVersion("pipeline", m.GetExpectedVersion(), row.p.GetVersion()); err != nil {
		return nil, err
	}
	if m.GetDatasetName() == "" {
		return nil, invalid("dataset_name", "required")
	}
	cfg, err := jsonb(m.GetSourceConfig())
	if err == nil {
		cfg, err = sqlBackend(row.p.GetSourceType(), cfg, row.p.GetSourceConfig())
	}
	if err == nil {
		cfg, err = jsonb(cfg)
	}
	if err != nil {
		return nil, invalid("source_config", "not JSON")
	}
	before := clonePipeline(row.p)
	creds := row.creds
	next := &pipelineRow{p: clonePipeline(row.p), creds: row.creds}
	if err := s.setPipelineCredentials(next, m.GetSourceCredentials(), m.GetConnectionSlug(), m.GetClearCredentials()); err != nil {
		return nil, err
	}
	p := next.p
	if dn := defaultStr(m.GetDisplayName(), m.GetName()); dn != "" {
		p.DisplayName, p.Name = dn, dn
	}
	p.SourceConfig = cfg
	p.DatasetName = m.GetDatasetName()
	p.Schedule = trimSchedule(m.GetSchedule())
	p.WriteDisposition = defaultStr(m.GetWriteDisposition(), "append")
	if s.Legacy {
		p.WriteDisposition = m.GetWriteDisposition() // an older one stores it empty
	}
	p.MergeStrategy = m.GetMergeStrategy()
	p.Enabled = m.GetEnabled()
	if !proto.Equal(before, p) || creds != next.creds {
		p.Version = s.nextVersion()
		p.UpdatedAt = now()
	}
	row.p, row.creds = p, next.creds
	answer := clonePipeline(p)
	if s.Legacy {
		answer.DltName, answer.CreatedAt = "", "0001-01-01T00:00:00Z" // an older answer leaves these unset
	}
	return connect.NewResponse(&pipelinev1.UpdatePipelineResponse{Pipeline: answer}), nil
}

func (s *Server) pipelineDependants(slug string) []*pipelinev1.Dependant {
	var deps []*pipelinev1.Dependant
	for _, w := range s.workflows {
		for _, st := range w.GetSteps() {
			if st.GetKind() == "pipeline" && st.GetRefSlug() == slug {
				deps = append(deps, &pipelinev1.Dependant{Kind: "workflow", Id: w.GetId(), Slug: w.GetSlug()})
			}
		}
	}
	for _, r := range s.transformations {
		if r.t.GetTriggerAfterPipelineSlug() == slug {
			deps = append(deps, &pipelinev1.Dependant{Kind: "transformation", Id: r.t.GetId(), Slug: r.t.GetSlug()})
		}
	}
	return deps
}

func (h *pipelines) DeletePipeline(_ context.Context, req *connect.Request[pipelinev1.DeletePipelineRequest]) (*connect.Response[pipelinev1.DeletePipelineResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.pipelineByID(req.Msg.GetId())
	if row == nil {
		return nil, notFound("pipeline")
	}
	if row.p.GetArchivedAt() != "" {
		return connect.NewResponse(&pipelinev1.DeletePipelineResponse{}), nil
	}
	if err := checkVersion("pipeline", req.Msg.GetExpectedVersion(), row.p.GetVersion()); err != nil {
		return nil, err
	}
	if deps := s.pipelineDependants(row.p.GetSlug()); len(deps) > 0 {
		return nil, inUse("pipeline", deps)
	}
	row.p.ArchivedAt = now()
	row.p.Version = s.nextVersion()
	return connect.NewResponse(&pipelinev1.DeletePipelineResponse{}), nil
}

// --- transformations ---

type transformations struct {
	transformationv1connect.UnimplementedTransformationServiceHandler
	s *Server
}

func cloneTransformation(t *transformationv1.Transformation) *transformationv1.Transformation {
	return proto.Clone(t).(*transformationv1.Transformation)
}

func normalizeSchemas(in []string) []string {
	out := []string{}
	for _, n := range in {
		n = strings.ToLower(strings.TrimSpace(n))
		if n != "" && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *Server) resolveTrigger(t *transformationv1.Transformation, slug string) error {
	t.TriggerAfterPipelineId, t.TriggerAfterPipelineSlug = "", ""
	if slug == "" {
		return nil
	}
	p := s.livePipelineBySlug(slug)
	if p == nil {
		return invalid("trigger_after_pipeline_slug", "no pipeline "+slug)
	}
	t.TriggerAfterPipelineId, t.TriggerAfterPipelineSlug = p.p.GetId(), slug
	return nil
}

func (h *transformations) CreateTransformation(_ context.Context, req *connect.Request[transformationv1.CreateTransformationRequest]) (*connect.Response[transformationv1.CreateTransformationResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validSlug("slug", m.GetSlug()); err != nil {
		return nil, err
	}
	if s.transformationBy("", m.GetSlug()) != nil {
		return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Errorf("transformation %q exists", m.GetSlug()))
	}
	t := &transformationv1.Transformation{
		Id:          s.newID(),
		Slug:        m.GetSlug(),
		DisplayName: defaultStr(m.GetDisplayName(), defaultStr(m.GetName(), m.GetSlug())),
		RepoUrl:     m.GetRepoUrl(),
		RepoRef:     defaultStr(m.GetRepoRef(), "main"),
		Schedule:    trimSchedule(m.GetSchedule()),
		DbtSelector: m.GetDbtSelector(),
		Schemas:     normalizeSchemas(m.GetSchemas()),
		Enabled:     m.Enabled == nil || m.GetEnabled(),
		CreatedAt:   now(),
	}
	t.Name = t.GetDisplayName()
	if err := s.resolveTrigger(t, m.GetTriggerAfterPipelineSlug()); err != nil {
		return nil, err
	}
	row := &transformationRow{t: t, creds: m.GetGitCredentials()}
	t.HasGitCredentials = row.creds != ""
	t.GitCredentialsFingerprint = fingerprint("transformation", row.creds)
	t.Version = s.nextVersion()
	s.transformations = append(s.transformations, row)
	return connect.NewResponse(&transformationv1.CreateTransformationResponse{Transformation: cloneTransformation(t)}), nil
}

func (h *transformations) ListTransformations(_ context.Context, _ *connect.Request[transformationv1.ListTransformationsRequest]) (*connect.Response[transformationv1.ListTransformationsResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &transformationv1.ListTransformationsResponse{}
	for _, r := range s.transformations {
		t := cloneTransformation(r.t)
		t.HasGitCredentials, t.GitCredentialsFingerprint = false, ""
		out.Transformations = append(out.Transformations, t)
	}
	return connect.NewResponse(out), nil
}

func (h *transformations) GetTransformation(_ context.Context, req *connect.Request[transformationv1.GetTransformationRequest]) (*connect.Response[transformationv1.GetTransformationResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.transformationBy(req.Msg.GetId(), req.Msg.GetSlug())
	if row == nil {
		return nil, notFound("transformation")
	}
	return connect.NewResponse(&transformationv1.GetTransformationResponse{Transformation: cloneTransformation(row.t)}), nil
}

func (h *transformations) UpdateTransformation(_ context.Context, req *connect.Request[transformationv1.UpdateTransformationRequest]) (*connect.Response[transformationv1.UpdateTransformationResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.transformationBy(m.GetId(), "")
	if row == nil || m.GetId() == "" {
		return nil, notFound("transformation")
	}
	if m.GetSlug() != "" && m.GetSlug() != row.t.GetSlug() {
		return nil, invalid("slug", "cannot change")
	}
	if err := checkVersion("transformation", m.GetExpectedVersion(), row.t.GetVersion()); err != nil {
		return nil, err
	}
	if m.GetGitCredentials() != "" && m.GetClearGitCredentials() {
		return nil, invalid("clear_git_credentials", "not with git_credentials")
	}
	before, beforeCreds := cloneTransformation(row.t), row.creds
	t := cloneTransformation(row.t)
	if dn := defaultStr(m.GetDisplayName(), m.GetName()); dn != "" {
		t.DisplayName, t.Name = dn, dn
	}
	t.RepoUrl = m.GetRepoUrl()
	t.RepoRef = defaultStr(m.GetRepoRef(), "main")
	t.Schedule = trimSchedule(m.GetSchedule())
	t.DbtSelector = m.GetDbtSelector()
	t.Enabled = m.GetEnabled()
	if m.GetSchemas() != nil {
		t.Schemas = normalizeSchemas(m.GetSchemas().GetNames())
	}
	if err := s.resolveTrigger(t, m.GetTriggerAfterPipelineSlug()); err != nil {
		return nil, err
	}
	creds := row.creds
	switch {
	case m.GetClearGitCredentials():
		creds = ""
	case m.GetGitCredentials() != "":
		creds = m.GetGitCredentials()
	case creds != "" && m.GetRepoUrl() != before.GetRepoUrl():
		return nil, invalid("git_credentials", "stored credentials are for another repository: enter them again")
	}
	t.HasGitCredentials = creds != ""
	t.GitCredentialsFingerprint = fingerprint("transformation", creds)
	if !proto.Equal(before, t) || creds != beforeCreds {
		t.Version = s.nextVersion()
	}
	row.t, row.creds = t, creds
	answer := cloneTransformation(t)
	if s.Legacy {
		answer.CreatedAt = "0001-01-01T00:00:00Z"
	}
	return connect.NewResponse(&transformationv1.UpdateTransformationResponse{Transformation: answer}), nil
}

func (h *transformations) DeleteTransformation(_ context.Context, req *connect.Request[transformationv1.DeleteTransformationRequest]) (*connect.Response[transformationv1.DeleteTransformationResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.transformationBy(req.Msg.GetId(), "")
	if row == nil || req.Msg.GetId() == "" {
		return nil, notFound("transformation")
	}
	if err := checkVersion("transformation", req.Msg.GetExpectedVersion(), row.t.GetVersion()); err != nil {
		return nil, err
	}
	var deps []*pipelinev1.Dependant
	for _, w := range s.workflows {
		for _, st := range w.GetSteps() {
			if st.GetKind() == "transformation" && st.GetRefSlug() == row.t.GetSlug() {
				deps = append(deps, &pipelinev1.Dependant{Kind: "workflow", Id: w.GetId(), Slug: w.GetSlug()})
			}
		}
	}
	if len(deps) > 0 {
		return nil, inUse("transformation", deps)
	}
	s.transformations = slices.DeleteFunc(s.transformations, func(r *transformationRow) bool { return r == row })
	return connect.NewResponse(&transformationv1.DeleteTransformationResponse{}), nil
}

// --- workflows ---

type workflows struct {
	workflowv1connect.UnimplementedWorkflowServiceHandler
	s *Server
}

func cloneWorkflow(w *workflowv1.Workflow) *workflowv1.Workflow {
	return proto.Clone(w).(*workflowv1.Workflow)
}

// resolveSteps resolves the requested steps' targets and their failure
// policies (retries, retry_delay_seconds, on_failure) as workspace-api does
// (its workspace.keepStepPolicies): a field the request leaves absent takes
// the value of the stored step that runs the same target, matched by kind
// and target id, or the default (0, 0, "stop") for a new step; a read always
// sets all three, on_failure "" read as "stop". stored is nil on a create.
// With Legacy set, as a workspace before 0.93.0, the fields are ignored on
// input and absent from every answer.
func (s *Server) resolveSteps(in, stored []*workflowv1.WorkflowStep) ([]*workflowv1.WorkflowStep, error) {
	if len(in) < 1 || len(in) > 20 {
		return nil, invalid("steps", "1 to 20 steps")
	}
	out := make([]*workflowv1.WorkflowStep, 0, len(in))
	seen := map[string]bool{}
	for i, st := range in {
		key := st.GetKind() + "/" + st.GetRefSlug()
		if seen[key] {
			return nil, invalid(fmt.Sprintf("steps[%d]", i), "each target at most once")
		}
		seen[key] = true
		step := &workflowv1.WorkflowStep{Kind: st.GetKind(), RefSlug: st.GetRefSlug(), Position: int32(i)}
		switch st.GetKind() {
		case "pipeline":
			p := s.livePipelineBySlug(st.GetRefSlug())
			if p == nil {
				return nil, invalid(fmt.Sprintf("steps[%d].ref_slug", i), "no pipeline "+st.GetRefSlug())
			}
			step.RefId, step.Name = p.p.GetId(), p.p.GetDisplayName()
		case "transformation":
			t := s.transformationBy("", st.GetRefSlug())
			if t == nil {
				return nil, invalid(fmt.Sprintf("steps[%d].ref_slug", i), "no transformation "+st.GetRefSlug())
			}
			step.RefId, step.Name = t.t.GetId(), t.t.GetDisplayName()
		default:
			return nil, invalid(fmt.Sprintf("steps[%d].kind", i), "pipeline or transformation")
		}
		if !s.Legacy {
			if err := keepStepPolicy(fmt.Sprintf("steps[%d]", i), step, st, stored); err != nil {
				return nil, err
			}
		}
		out = append(out, step)
	}
	return out, nil
}

// keepStepPolicy sets step's failure policy from the request's step in, each
// absent field from the stored step of the same kind and target id (the
// defaults for a new one), and validates the result as workspace-api's
// validateStepPolicy does.
func keepStepPolicy(field string, step, in *workflowv1.WorkflowStep, stored []*workflowv1.WorkflowStep) error {
	old := &workflowv1.WorkflowStep{}
	for _, st := range stored {
		if st.GetKind() == step.GetKind() && st.GetRefId() == step.GetRefId() {
			old = st
			break
		}
	}
	retries, delay, onFailure := old.GetRetries(), old.GetRetryDelaySeconds(), old.GetOnFailure()
	if in.Retries != nil {
		retries = in.GetRetries()
	}
	if in.RetryDelaySeconds != nil {
		delay = in.GetRetryDelaySeconds()
	}
	if in.OnFailure != nil {
		onFailure = in.GetOnFailure()
	}
	if retries < 0 || retries > 5 {
		return invalid(field+".retries", "retries must be 0 to 5")
	}
	if delay < 0 || delay > 3600 {
		return invalid(field+".retry_delay_seconds", "retry_delay_seconds must be 0 to 3600")
	}
	switch onFailure {
	case "":
		onFailure = "stop"
	case "stop", "continue":
	default:
		return invalid(field+".on_failure", `on_failure must be "stop" or "continue"`)
	}
	step.Retries, step.RetryDelaySeconds, step.OnFailure = &retries, &delay, &onFailure
	return nil
}

func (h *workflows) CreateWorkflow(_ context.Context, req *connect.Request[workflowv1.CreateWorkflowRequest]) (*connect.Response[workflowv1.CreateWorkflowResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validSlug("slug", m.GetSlug()); err != nil {
		return nil, err
	}
	if s.workflowBy("", m.GetSlug()) != nil {
		return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Errorf("workflow %q exists", m.GetSlug()))
	}
	steps, err := s.resolveSteps(m.GetSteps(), nil)
	if err != nil {
		return nil, err
	}
	w := &workflowv1.Workflow{
		Id:          s.newID(),
		Slug:        m.GetSlug(),
		DisplayName: s.workflowDisplayName(defaultStr(m.GetDisplayName(), defaultStr(m.GetName(), m.GetSlug()))),
		Description: m.GetDescription(),
		Schedule:    trimSchedule(m.GetSchedule()),
		Enabled:     m.Enabled == nil || m.GetEnabled(),
		Steps:       steps,
		CreatedAt:   now(),
	}
	w.Name = w.GetDisplayName()
	w.Version = s.nextVersion()
	s.workflows = append(s.workflows, w)
	return connect.NewResponse(&workflowv1.CreateWorkflowResponse{Workflow: cloneWorkflow(w)}), nil
}

func (h *workflows) ListWorkflows(_ context.Context, _ *connect.Request[workflowv1.ListWorkflowsRequest]) (*connect.Response[workflowv1.ListWorkflowsResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &workflowv1.ListWorkflowsResponse{}
	for _, w := range s.workflows {
		out.Workflows = append(out.Workflows, cloneWorkflow(w))
	}
	return connect.NewResponse(out), nil
}

func (h *workflows) GetWorkflow(_ context.Context, req *connect.Request[workflowv1.GetWorkflowRequest]) (*connect.Response[workflowv1.GetWorkflowResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.workflowBy(req.Msg.GetId(), req.Msg.GetSlug())
	if w == nil {
		return nil, notFound("workflow")
	}
	return connect.NewResponse(&workflowv1.GetWorkflowResponse{Workflow: cloneWorkflow(w)}), nil
}

func (h *workflows) UpdateWorkflow(_ context.Context, req *connect.Request[workflowv1.UpdateWorkflowRequest]) (*connect.Response[workflowv1.UpdateWorkflowResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.workflowBy(m.GetId(), "")
	if w == nil || m.GetId() == "" {
		return nil, notFound("workflow")
	}
	if m.GetSlug() != "" && m.GetSlug() != w.GetSlug() {
		return nil, invalid("slug", "cannot change")
	}
	if err := checkVersion("workflow", m.GetExpectedVersion(), w.GetVersion()); err != nil {
		return nil, err
	}
	steps, err := s.resolveSteps(m.GetSteps(), w.GetSteps())
	if err != nil {
		return nil, err
	}
	next := cloneWorkflow(w)
	if dn := s.workflowDisplayName(defaultStr(m.GetDisplayName(), m.GetName())); dn != "" {
		next.DisplayName, next.Name = dn, dn
	}
	next.Description = m.GetDescription()
	next.Schedule = trimSchedule(m.GetSchedule())
	next.Enabled = m.GetEnabled()
	next.Steps = steps
	if !proto.Equal(w, next) {
		next.Version = s.nextVersion()
	}
	s.workflows[slices.Index(s.workflows, w)] = next
	return connect.NewResponse(&workflowv1.UpdateWorkflowResponse{Workflow: cloneWorkflow(next)}), nil
}

func (h *workflows) DeleteWorkflow(_ context.Context, req *connect.Request[workflowv1.DeleteWorkflowRequest]) (*connect.Response[workflowv1.DeleteWorkflowResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.workflowBy(req.Msg.GetId(), "")
	if w == nil || req.Msg.GetId() == "" {
		return nil, notFound("workflow")
	}
	if err := checkVersion("workflow", req.Msg.GetExpectedVersion(), w.GetVersion()); err != nil {
		return nil, err
	}
	s.workflows = slices.DeleteFunc(s.workflows, func(x *workflowv1.Workflow) bool { return x == w })
	return connect.NewResponse(&workflowv1.DeleteWorkflowResponse{}), nil
}

// --- connections ---

type connections struct {
	connectionv1connect.UnimplementedConnectionServiceHandler
	s *Server
}

func cloneConnection(c *connectionv1.Connection) *connectionv1.Connection {
	return proto.Clone(c).(*connectionv1.Connection)
}

// AddConnection seeds a connection, as the console's consent flow would.
func (s *Server) AddConnection(slug, displayName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &connectionv1.Connection{
		Id: s.newID(), Type: "google", Slug: slug, DisplayName: displayName, Name: displayName,
		Status: "active", Email: slug + "@example.com", Scopes: []string{"spreadsheets.readonly"},
		CreatedAt: now(), CredentialsFingerprint: fingerprint("connection", slug),
	}
	c.Version = s.nextVersion()
	s.connections = append(s.connections, c)
}

func (h *connections) CreateConnection(_ context.Context, req *connect.Request[connectionv1.CreateConnectionRequest]) (*connect.Response[connectionv1.CreateConnectionResponse], error) {
	s, m := h.s, req.Msg
	if m.GetGoogleGrantId() == "" {
		return nil, invalid("google_grant_id", "required")
	}
	if m.GetSlug() != "" {
		if err := validSlug("slug", m.GetSlug()); err != nil {
			return nil, err
		}
		s.mu.Lock()
		taken := s.connectionBy("", m.GetSlug()) != nil
		s.mu.Unlock()
		if taken {
			return nil, connect.NewError(connect.CodeAlreadyExists, fmt.Errorf("connection %q exists", m.GetSlug()))
		}
	}
	s.AddConnection(m.GetSlug(), defaultStr(m.GetDisplayName(), m.GetSlug()+"@example.com"))
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.connectionBy("", m.GetSlug())
	c.CredentialsFingerprint = fingerprint("connection", m.GetGoogleGrantId())
	return connect.NewResponse(&connectionv1.CreateConnectionResponse{Connection: cloneConnection(c)}), nil
}

func (h *connections) ListConnections(_ context.Context, _ *connect.Request[connectionv1.ListConnectionsRequest]) (*connect.Response[connectionv1.ListConnectionsResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &connectionv1.ListConnectionsResponse{}
	for _, c := range s.connections {
		out.Connections = append(out.Connections, cloneConnection(c))
	}
	return connect.NewResponse(out), nil
}

func (h *connections) GetConnection(_ context.Context, req *connect.Request[connectionv1.GetConnectionRequest]) (*connect.Response[connectionv1.GetConnectionResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.connectionBy(req.Msg.GetId(), req.Msg.GetSlug())
	if c == nil {
		return nil, notFound("connection")
	}
	return connect.NewResponse(&connectionv1.GetConnectionResponse{Connection: cloneConnection(c)}), nil
}

func (h *connections) UpdateConnection(_ context.Context, req *connect.Request[connectionv1.UpdateConnectionRequest]) (*connect.Response[connectionv1.UpdateConnectionResponse], error) {
	s, m := h.s, req.Msg
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.connectionBy(m.GetId(), "")
	if c == nil || m.GetId() == "" {
		return nil, notFound("connection")
	}
	if m.GetSlug() != "" && m.GetSlug() != c.GetSlug() {
		return nil, invalid("slug", "cannot change")
	}
	if err := checkVersion("connection", m.GetExpectedVersion(), c.GetVersion()); err != nil {
		return nil, err
	}
	next := cloneConnection(c)
	if m.GetDisplayName() != "" {
		next.DisplayName, next.Name = m.GetDisplayName(), m.GetDisplayName()
	}
	if g := m.GetGoogleGrantId(); g != "" {
		next.CredentialsFingerprint = fingerprint("connection", g)
	}
	if !proto.Equal(c, next) {
		next.Version = s.nextVersion()
	}
	s.connections[slices.Index(s.connections, c)] = next
	return connect.NewResponse(&connectionv1.UpdateConnectionResponse{Connection: cloneConnection(next)}), nil
}

func (h *connections) DeleteConnection(_ context.Context, req *connect.Request[connectionv1.DeleteConnectionRequest]) (*connect.Response[connectionv1.DeleteConnectionResponse], error) {
	s := h.s
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.connectionBy(req.Msg.GetId(), "")
	if c == nil || req.Msg.GetId() == "" {
		return nil, notFound("connection")
	}
	if err := checkVersion("connection", req.Msg.GetExpectedVersion(), c.GetVersion()); err != nil {
		return nil, err
	}
	for _, r := range s.pipelines {
		if r.p.GetConnectionId() == c.GetId() && r.p.GetArchivedAt() == "" {
			return nil, inUse("connection", []*pipelinev1.Dependant{{Kind: "pipeline", Id: r.p.GetId(), Slug: r.p.GetSlug()}})
		}
	}
	s.connections = slices.DeleteFunc(s.connections, func(x *connectionv1.Connection) bool { return x == c })
	return connect.NewResponse(&connectionv1.DeleteConnectionResponse{}), nil
}
