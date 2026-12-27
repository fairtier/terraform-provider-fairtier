# Contributing

Thanks for your interest in the FairTier provider.

## Build, test, lint

```bash
go build ./...
go test -race -count=1 ./...
golangci-lint run          # golangci-lint fmt applies gofumpt
```

CI runs `go vet`, `golangci-lint` and `go test -race` on every pull request,
with Terraform and OpenTofu installed: the unit tests drive the provider
through Terraform against `internal/fakeserver`, an in-memory workspace, and
the zero-diff check's own test runs with both tools (it is skipped locally for
a tool that is not on `PATH`, and fails in CI).

The `check` job runs the zero-diff check (`tools/zerodiff`) and the acceptance
tests (`TF_ACC=1`, `TestAcc*`) against a real workspace when the repository
has the secrets `FAIRTIER_URL` and `FAIRTIER_TOKEN`: on `master`, daily and by
hand, never on a pull request, whose code would get the token. Run them
locally against a workspace of your own before asking for a merge.

## Ground rules

- **The provider talks to workspace-api only**, never to a FairTier control
  plane service, so it works for a self-hosted workspace. `depguard` fails the
  build on an import of the control plane.
- **workspace-api is a dependency at a released tag**, never a branch: its
  generated Connect clients are the provider's API. A field the provider needs
  that the API lacks is a change to workspace-api first, then a release, then
  the bump here.
- **When the API surprises a declarative client** (a field that can't be read
  back, a default filled in, a non-deterministic order), teach
  `internal/fakeserver` the same behaviour, so the unit tests keep the
  provider honest about it.
- **This is a public repository:** no secrets, credentials, internal hostnames
  or customer names, in code, tests, comments or CI logs. The check's report
  prints counts, kinds and attribute names only.

## Reporting security issues

See [SECURITY.md](./SECURITY.md) — please do not open public issues for
vulnerabilities.
