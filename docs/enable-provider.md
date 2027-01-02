# Enable a provider on an engine host

For host preparation see `runbook:tether-fleet-host-install`. For the proof that admits a worker to the Ops pool see `runbook:add-policy-engine-host`.

Keep ordinary routing disabled through the proof. Record the host, adapter version,
exit codes and group names. Never print or copy a login file, put credentials in a
launch request or capture raw provider output in a report.

1. As the engine service user, check the installed adapter and its account on each
   host. Only Chrispian signs in, separately on each machine. See the provider
   sign-in guide `runbook:provider-sign-in` (Tesseract 01MATW4BZ7J0AFMQAGZMV7VMGZ). For Agy, check
   `agy --version` and `agy usage`. On a file-backed headless installation also run
   `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 agy usage`. A locked keyring can make the
   first command ask for sign-in even when the second shows quotas.
2. Check the same command inside a fresh private Tether workspace. For Agy 1.6.7
   file storage, the host setting below selects the service user's login directory.
   Prefer `antigravity-oauth-token-unified` and its `-session` marker together.
   If either is absent, link only `antigravity-oauth-token`. Existing single-file
   logins need no new sign-in. Selected files must be regular files. Without
   a usable login, preparation fails. Never copy a login or mix formats.
   Keep settings, history, plugins and the rest of HOME private. Use separate OS
   accounts for mutually untrusted users. A link permits writes such as token refresh.
   Leave the setting absent on keyring hosts or installs with another login layout.

   ```yaml
   tether:
     adapters:
       agy: [/home/u/.local/bin/agy, acp]
     agy_login_dir: /home/u/.gemini/antigravity-cli
   ```

3. After review acceptance, take the service deploy slot, back up and verify the
   previous revision and settings, install the reviewed build and reload through
   the host supervisor. Check reattachment and repeat the private usage probe.
   Keep hosts without successful checks out of routing. To probe a branch before
   deployment, from the repository root run
   `TETHER_TEST_AGY_LOGIN_DIR="$HOME/.gemini/antigravity-cli" go test -count=1 ./internal/host -run '^TestAgyPrivateUsage$'`
   as the signed-in service user with the service HOME. This prepares a local
   private session and runs only `agy usage` in its environment.
4. Under the Ops deploy slot back up policy.yaml and verify the backup. Keep
   `routing.providers.agy.enabled` false. Include the verified host in the
   provider's hosts and add a temporary kind restricted to that host, for example
   `agy-canary: {worker: {definition: worker, adapter: agy}, hosts: [agent-os-engine]}`.
   Copy the research kind's reviewer and empty `on_accept: []` into that example
   and require cross-provider review. Use one small research task tagged
   `ready` and `agy-canary` (only one kind tag). A pinned role can
   select a disabled provider. Leave normal kinds unpinned.
5. Read the task's activity feed. Inspect the `worker.launched` event, session,
   host and `payload.routing` selection and usage. Check the actual research
   result, cross-provider reviewer verdict and completion. An ACP handshake,
   quota display or a reply containing "Authentication required" cannot prove a turn.
   Compare the policy binding with usage-monitor's read-only capacity view
   (Agy Gemini uses `antigravity` and `Gemini Models`). Never trigger collection.
6. Remove the temporary kind even on failure. Only after success enable the
   provider for proven hosts, check policy reload and read the next normal
   routing decision. On failure leave routing disabled, restore the previous
   settings and binary as needed, reload, verify dependent calls and release
   slots. Record the launch evidence and rollback in the task receipt.
