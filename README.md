# terraform-provider-fairtier

A Terraform and OpenTofu provider for one FairTier workspace: its pipelines,
transformations, workflows and connections. It talks only to the workspace's
own API (`workspace-api`, over ConnectRPC), never to a FairTier service, so it
works the same for a self-hosted workspace.

> **Status: CI-only, not published.** The provider is not on the Terraform or
> OpenTofu registry, and there is no release. It exists first as a **check**:
> if the mainstream infrastructure-as-code tools can drive a workspace
> deterministically (read, plan, apply, plan again with no changes), nothing
> about a workspace is hidden in one client. Its schema may change without
> notice until it is published.

Built against workspace-api 0.114.0 (its Go module, at that tag). Against a
workspace from 0.85.0 on, whose saves answer with the resource as stored, the
provider takes a save's answer as its state, with no read after it. Older
workspaces work too, at a cost:

- before 0.85.0, an update's answer is not the stored resource, so the
  provider reads the pipeline or transformation back after it; and a
  pipeline updated through another client without a `write_disposition`
  reads back with an empty one;
- before 0.83.0, a disabled pipeline or transformation is created enabled
  and disabled by a second write;
- before 0.93.0, a workflow step has no failure policy: one left out reads
  as the defaults, and one that is set fails the apply (the workspace saved
  the workflow without it).

## Resources

| Resource | What it is | Kept in git as |
|---|---|---|
| `fairtier_pipeline` | A dlt ingestion job: one source, loaded into Iceberg tables. Destroying it archives it (run history kept). | `pipelines/<name>.yaml` |
| `fairtier_transformation` | Which dbt project to run, and when. Not the dbt project's files. | `transformations/<name>.yaml` |
| `fairtier_workflow` | A linear list of pipeline and transformation steps on one schedule, each with its own failure policy. | `workflows/<name>.yaml` |
| `fairtier_connection` | One authorization to an external system (a Google account). Usually connected in the workspace console and imported. | (API only) |

There is no `fairtier_access_token`: access tokens are minted by a person's
sign-in by design, and the API refuses to let a token mint another.

Every resource follows the same rules:

- **The name is the identity.** `name` is a lowercase DNS label, unique per
  kind, fixed at create; it is the resource's id in Terraform, its file path
  in git, and what other resources refer to it by. Changing it replaces the
  resource. `display_name` is the mutable label the console shows, kept as
  written; one with whitespace at its start or end, or of whitespace only,
  fails the plan (workspace-api 0.87.0 and later refuse it too; older ones
  stored it padded, or trimmed it for workflows and connections, which made
  the apply fail as an inconsistent result). An empty one fails the plan
  too: leave `display_name` out for the default. A name a workspace stored
  padded before 0.87.0 still reads, imports and plans clean; the next update
  of that resource needs `display_name` written without the spaces (for a
  connection, a re-grant included).
- **Import by name:** `terraform import fairtier_pipeline.orders orders`, or an
  `import` block with `id = "orders"`.
- **Updates are whole-state and versioned.** Every update sends the full
  desired state with the `version` last read; if anything changed the resource
  since (the console, MCP, a git push), the workspace refuses it and nothing is
  written. Run `plan` again to see the change.
- **The server's `uid` is a precondition.** Updates and deletes go to the uid
  the resource had when it was imported or created, so a resource deleted and
  recreated under the same name elsewhere is never overwritten: Terraform sees
  it as gone, and creating it again fails until you import the new one.
- **Fixed fields replace.** A pipeline's `source_type` and a connection's
  `type` cannot change in place. A replace deletes first, and the workspace
  refuses to delete a pipeline a workflow step or a transformation's
  `trigger_after_pipeline` still names (names are unique, so
  `create_before_destroy` cannot help): change those references in one apply,
  rename or replace the pipeline in the next.
- **Secrets are write-only.** `source_credentials` (pipelines) and
  `git_credentials` (transformations) are never read back. They are kept in
  state as you gave them (marked sensitive: protect your state), and the
  workspace's keyed fingerprint of what it holds shows a change made outside
  Terraform as a diff. Leaving them unset keeps whatever the workspace holds;
  removing them from a configuration that set them drops them. Moving a
  transformation's `repo_url` to another repository needs its
  `git_credentials` in the configuration: the workspace does not keep stored
  ones for another repository.

## Use

```hcl
terraform {
  required_providers {
    fairtier = { source = "fairtier/fairtier" }
  }
}

# Or FAIRTIER_URL and FAIRTIER_TOKEN in the environment.
provider "fairtier" {
  url   = "https://api.workspace.example.com"
  token = var.fairtier_token # a workspace access token with workspace:manage
}                            # (or workspace:inspect, to plan only)

resource "fairtier_pipeline" "orders" {
  name         = "orders"
  source_type  = "rest_api"
  dataset_name = "shop"
  schedule     = "0 6 * * *"
  source_config = jsonencode({
    client    = { base_url = "https://api.example.com/v1/" }
    resources = ["orders"]
  })
}

resource "fairtier_transformation" "marts" {
  name                   = "marts"
  schemas                = ["staging", "marts"]
  trigger_after_pipeline = fairtier_pipeline.orders.name
}

resource "fairtier_workflow" "nightly" {
  name     = "nightly"
  schedule = "0 2 * * *"
  steps = [
    # Run again up to 3 times, 60, 120 and 240 seconds apart, and run the
    # transformation even when the pipeline still fails.
    {
      kind                = "pipeline"
      target              = fairtier_pipeline.orders.name
      retries             = 3
      retry_delay_seconds = 60
      on_failure          = "continue"
    },
    { kind = "transformation", target = fairtier_transformation.marts.name },
  ]
}
```

A workflow step's failure policy is three attributes: `retries` (0 to 5:
how many times a failed attempt is run again, each attempt a run of its own),
`retry_delay_seconds` (0 to 3600: the wait before the first retry, doubled
before each further one) and `on_failure` (`"stop"` skips the later steps,
`"continue"` runs them anyway; the run still ends failed). Each is managed
only when it is set:

- **Set**, it is the value: a change in the console shows as a diff, and the
  apply puts it back.
- **Left out**, Terraform does not manage it, as the workspace does with a
  field an update leaves out: it keeps the value its step for the same
  target holds, wherever the step moves in the list, and a new step gets the
  defaults (`0`, `0`, `"stop"`). The plan shows that value, so a change made
  in the console is never a diff and never undone. Removing an attribute from
  the configuration therefore keeps the last value; to reset one, write the
  default (`retries = 0`).

The token is a workspace access token with the `workspace:manage` scope,
minted by a workspace administrator in the workspace console (a token the
workspace owns, for CI, outlives the person who made it). Access tokens exist
only while the workspace runs with MCP enabled (`MCP_ENABLED`); without it the
API accepts no token at all.

### Plan-only CI: a token that cannot write

A job that only plans (`terraform plan` on a pull request, a drift check, a
refresh, an `import`) does not need a token that can delete. Give it a token
with the `workspace:inspect` scope instead (workspace-api 0.109.0 and later,
in its final form from 0.111.0; the console's AI agents page offers it as
*Read through the API*): the workspace accepts it on what a plan reads (`Get`
and `List` of pipelines, transformations, workflows, connections and
warehouses, and the catalog's tables) and refuses everything else, every
write included, with `PERMISSION_DENIED`, so an `apply` with it fails at the
first change and changes nothing. Keep the `workspace:manage` token for the
job that applies, on the default branch.

```yaml
# GitHub Actions: plan on pull requests with the read-only token.
- run: terraform plan -input=false -lock=false
  env:
    FAIRTIER_URL: ${{ secrets.FAIRTIER_URL }}
    FAIRTIER_TOKEN: ${{ secrets.FAIRTIER_INSPECT_TOKEN }}
```

A pull request's code runs with whatever token its job holds, so a
read-only token still reads every definition of those resources (and, on
workspace-api 0.109.0 and 0.110.0, everything a manage token reads); treat
it as a secret. The
provider's own zero-diff check below reads only, and its test runs it with
an inspect token.

Since nothing is published, install the provider from source with a
`dev_overrides` entry in your CLI configuration:

```bash
mkdir -p "$HOME/.terraform.d/fairtier"
go build -o "$HOME/.terraform.d/fairtier/terraform-provider-fairtier" .
cat > ~/.terraformrc <<EOF
provider_installation {
  dev_overrides { "fairtier/fairtier" = "$HOME/.terraform.d/fairtier" }
  direct {}
}
EOF
```

`source_config` is compared as JSON, not as text: write it with
`jsonencode`. The workspace keeps it in its own key order and spacing, and the
provider reads it back in `jsonencode`'s spelling. One thing the workspace
fills in: a `sql_database` pipeline without a `backend` gets `"pyarrow"` on
create and keeps its stored one on an update that leaves it out, so the
provider refuses a plan without `backend` wherever the workspace would put
one back. Schedules are written without surrounding spaces (the workspace
trims them).

The definition files in git and this provider write the same resources. A
change pushed to git reaches the API within the workspace's adopt interval
(10 minutes by default), so a `plan` right after a push may not show it yet.

## The check

CI imports every pipeline, transformation, workflow and connection of a real
workspace by name, lets Terraform and OpenTofu write the configuration from
what they imported (`plan -generate-config-out`), plans again, and fails on any
change. It never applies. A resource that loses full read, update in place,
stable identity or import by name shows up there as a diff.

```bash
go build -o bin/terraform-provider-fairtier .
FAIRTIER_URL=https://api.workspace.example.com FAIRTIER_TOKEN=ftw_... \
  go run ./tools/zerodiff -binary terraform -provider-dir bin   # or -binary tofu
```

Its report is written for a public CI log: counts, kinds and the names of the
attributes that differ, never values; `-verbose` adds resource names. It only
reads, so a `workspace:inspect` token is enough for it; the acceptance test
below writes and needs `workspace:manage`.

The acceptance test then creates, updates in place, re-plans to nothing,
imports and destroys a throwaway pipeline and workflow (names starting
`tfacc-`, both disabled so nothing runs):

```bash
TF_ACC=1 FAIRTIER_URL=... FAIRTIER_TOKEN=... go test -run '^TestAcc' ./internal/provider/
```

Destroying a pipeline archives it, and purging archived pipelines is a
person's act (a token may not), so archived `tfacc-` pipelines accumulate in
the workspace until someone purges them.

In GitHub Actions the check runs on `master`, daily and by hand, never on a
pull request (it hands a `workspace:manage` token to the code it runs). It
reads the repository secrets `FAIRTIER_URL` and `FAIRTIER_TOKEN`, and is
skipped with a warning when they are not set.

## Pulumi

Pulumi consumes this provider directly through its Terraform bridge, with no
second codebase: `pulumi package add terraform-provider
./bin/terraform-provider-fairtier` generates an SDK (any Pulumi language, YAML
included) from the local binary. Verified with Pulumi 3.283 and
`terraform-provider` 1.5.1 against the in-memory workspace: `up`, a
`preview --expect-no-changes` afterwards, an in-place update and `destroy`.

## Development

```bash
go build ./...
go test -race -count=1 ./...   # unit tests; needs terraform (and tofu) on PATH
golangci-lint run
```

The unit tests run the provider through Terraform against an in-memory
workspace (`internal/fakeserver`) that copies the real API's rules a
declarative client depends on: versions, fixed names, archived pipelines,
JSONB re-encoding, defaults, the failure policy a workflow step keeps. See
[CONTRIBUTING.md](./CONTRIBUTING.md).

## License

Apache License 2.0; see [LICENSE](./LICENSE) and [NOTICE](./NOTICE).
