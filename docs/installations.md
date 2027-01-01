# Installing an agent on a paired Tether host

If the host still needs setup, follow `runbook:tether-fleet-host-install` and `runbook:provider-sign-in`. For Ops worker admission see `runbook:add-policy-engine-host`.

Each host owns its boot root, identity, adapter commands and session database. Register a separate service with enforced Substrate identity, an empty private boot root and a unique shim directory. Keep the listener on loopback behind a private transport. Never point two supervisors at the same processes, credentials for a federated identity or mutable session files.

## Prepare a catalog

Run `python3 scripts/agent_catalog.py PATH_TO_AGENT_SYSTEM LOCAL_MODEL_ID > catalog.json` with PyYAML installed. Add `--codex` when the operator has also configured an authenticated Codex ACP adapter. Review the output before distributing it to authorized machines. Each build reads the Git commit at HEAD and includes the authored role descriptions and available first-party SKILL.md documents. Only those texts are installed. Host hooks, permissions, delegated identities, live state, external service bindings, skill executables and secrets stay outside this catalog.

Use repeatable `--local-model ID` and `--codex-model ID` arguments to publish extra choices verified on this machine. Codex can use the account default or a listed model.

### Runtime profiles

A profile is what the owner picks for an agent's runtime. It names an `id`, a `label`, a `model` (with optional `models`), and optionally an `adapter` (default: the id) and an ACP session `mode`. The adapter is a key of `tether.adapters`; the mode is the permission preset the agent starts in. Tether refuses a catalog whose adapter is unknown or has no command on this host, and any mode that is not on the adapter's list below. Every non-local profile sets its mode explicitly (Claude's own default is `auto`), and `require_mode` makes the host stop the session rather than run it in another mode.

| Flag | Profile id | Adapter | Mode | What it can do |
|---|---|---|---|---|
| (always) | `local` | `local` | none | text only |
| `--codex` | `codex` | `codex` | `read-only` | reads its workspace; edits are asked |
| `--codex-work` | `codex-work` | `codex` | `workspace-write` | edits inside its workspace; writing elsewhere or reaching the network is asked |
| `--claude` | `claude` | `claude` | `acceptEdits` | edits inside its workspace; shell and other tools are asked |
| `--agy` | `agy` | `agy` | `default` | asks before edits and commands |

Allowed modes: Codex `read-only`, `workspace-write`; Claude `default`, `acceptEdits`, `plan`; Agy `default`, `accept-edits`, `plan`. Not offered, because they stop asking: Claude `auto` and `bypassPermissions`, Codex `agent` and `agent-full-access`. Questions that are asked go to the approvals queue and the hard floor still applies first ([approvals](approvals-floor.md)). `--claude-model`, `--agy-model` and `--codex-work-model` (default: the `--codex-model` list) add explicit model choices; a model list alone turns its profile on.

Each profile needs its adapter command in the host config, and the account that provider uses must be signed in for the host's user (Tether never reads or copies it):

```yaml
tether:
  adapters:
    codex: [node, /path/to/codex-acp]          # Codex account: CODEX_HOME (default ~/.codex)
    claude: [/path/to/claude-agent-acp]        # Claude account: CLAUDE_CONFIG_DIR or CLAUDE_CODE_OAUTH_TOKEN
    agy: [/path/to/agy, acp]                   # Agy (Google) account: agy's own login
```

An installation keeps its profile id as the launch runtime, its adapter as `acp.adapter` and its mode as `permission_mode`; `seat.lock` records the original profile, adapter and mode. A change moves between profiles and drops what the old one set. A `launch.json` edited to a mode that is not on the list is no longer a managed installation. Set `tether.codex_path` to the absolute path of the installed Codex executable if the adapter bundles an older CLI. The host supplies this as a default `CODEX_PATH` to Codex processes at launch. Confirm the model list with the same account and CLI. Verify an actual reply as a provider error can arrive as ordinary assistant text.

For local models on different ports, append optional `model-id=port` arguments after the default port in the operator's `local_acp.py` command. The chat client can only choose listed model IDs.

The service reads the catalog at startup. Update it with a reviewed snapshot, then reload Tether. Existing installations keep their version. They cannot be overwritten by the installation route. A new workspace has a distinct session and history.

Example configuration fragment for a text-only host using a local OpenAI-compatible model. Replace the paths and port for this installation. See [architecture](architecture.md) for the remaining identity, chat, listener and data settings.

```yaml
auth:
  mode: enforce
tether:
  install_catalog: /path/to/catalog.json
  boot_root: /path/to/boot
  root: /path/to/runtime
  agents_outlive_host: true
  adapters:
    local: [/usr/bin/python3, -I, /path/to/local_acp.py, "11434"]
```

The optional local ACP adapter makes text requests to IPv4 loopback only. It reads the installed role, sends up to five recent exchanges within a byte budget and stores up to twelve exchanges in the agent's private workspace. Model context windows still apply. There is no tool execution or access to installed skills through the text-only model. The Codex profile requires the runtime to accept read-only workspace mode. Review the account, available integrations and tool policy separately. A workspace is an application directory. Use separate OS accounts for mutually untrusted tenants.

## Pair the host

Issue separate Substrate API keys for `tether.session` and `tether.install`. Bind them to the designated owner's paired machine configuration in the chat app. Do not paste either credential into a role definition or log. The former grants broad session access to this service. The installation key grants creation, provider and model changes, removal and restore across installer-managed workspaces on this host. Review existing grants before upgrading. Revoke both when unpairing. Removing a roster entry has no effect on these keys.

With `install_catalog` enabled, these endpoints require `tether.install` access.

- `GET /installations` lists the revision, definition metadata, profiles, model choices and managed installations, including removed workspaces. It omits the role bodies and skill text.
- To create an agent, `POST /installations` accepts an optional `model` and requires `revision`, `name`, `workspace`, `definition` and `profile`. Use `custom` with a separate `instructions` field to create a personal role. The workspace must start with a lowercase letter and use at most 48 lowercase letters, digits and hyphens. The host stages a complete directory and renames it into place. An existing path returns 409. On an uncertain result, check the agent list before retrying.

### Manage a workspace

For management, post `action`, `workspace`, catalog `revision`, the installation's current `version` and `confirm: true` to the same endpoint. Refresh after any uncertain result. A stale version returns 409. An unavailable model or invalid request returns 422. Busy sessions, manual holds and pending context that would be lost block the edit with 423. Resolve pending work and stop a crashed agent before retrying.

- `change` takes `profile` and optional `model`. It stops the idle process, replaces the runtime selection atomically and clears the active provider reference under a maintenance hold. The previous reference remains available for recovery. The next message starts a new provider session. The chat history, role, skills, workspace and session ID remain. The installation lock records the original profile. The active profile comes from the launch file.
- `remove` moves the complete workspace to a private sibling directory named after the boot root with a `.removed` suffix. It reserves the workspace ID and leaves the session stopped and held. Include this directory in backups. No permanent erase is provided.
- `restore` returns a removed workspace to the boot root and releases the removal hold. It leaves the process stopped until the agent is opened.

Only standard installer layouts are eligible. Custom launches, symlinks and unrelated agents are excluded. If the service loses power during an edit, verify the workspace location, launch settings and native reference before releasing any remaining hold.

New installations use strict native resume. A mismatched runtime or unavailable session requires operator intervention. Stop and hold the session before changing the runtime reference. A confirmed handoff saves the previous reference and supplies context on the next prompt. Verify the new runtime and any pending actions before releasing a hold.

## Validation

Run `go test -race ./...`, `go vet ./...` and `python3 scripts/smoke_substrate.py`. The smoke uses test adapters. Run a separate real-provider check for each operator profile before relying on it. Use [the cutover runbook](cutover.md) for live data. The optional `scripts/rehearse_snapshot.py` creates a private read-only snapshot of the databases and session metadata plus a separate sandbox. It does not transfer credential homes or enable a live takeover. Check `audit.json` for busy work, changes during the copy and unmatched sessions. Never expose a rehearsal database to a production endpoint.

## Tools for created agents

`default_mcp` in the host settings names a `.mcp.json`-shaped file: this machine's tool set. Every agent created from a template gets it, and agents created earlier without one are given it at host start. A template may narrow it with `"mcp": ["name", ...]`; names the host does not have are left out. Without `default_mcp`, created agents have no tools.

**Auth mode.** The installation catalog (`install_catalog`) requires enforced authentication; an engine with auth off refuses to start with it ("installation catalog requires enforced authentication"). On an auth-off host, remove `install_catalog` from the config.
