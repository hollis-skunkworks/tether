# Tether desk preview

This Linux x86-64 preview opens Agent Chat as the home view of a signed-in Manifold app. It connects to existing chat services. The Tether v2 supervisor continues to run separately. The desk has its own identity, database and credentials.

## Open the preview

Extract the archive and run **Open Tether** in the Tether folder. The launcher uses Python 3 and your desktop browser. On first launch it opens a single-use account setup link. Create your owner account and keep the password. Subsequent launches use the same desk on `127.0.0.1:8791`. The preview stores its data under `$XDG_DATA_HOME/tether-desk-preview`, normally `~/.local/share/tether-desk-preview`. If the browser does not open, check the preview's `desk.log` and whether that port is available.

1. Open **Connections** in the agent sidebar and choose **Agent service** for Tether. Use a name you recognize, such as **Workshop**. Enter the service URL as the desk server sees it. Remote services require HTTPS. Local services can use loopback HTTP.
2. For a Tether v2 service, provide a dedicated token with `tether.session` scope. Use a trusted endpoint and a test account. The desk stores the token in a private file on this machine, readable by the operating system account that runs the desk. The file is unencrypted. A token grants the session privileges of its issuing service.
3. After connecting, choose **Add to chat** for each desired agent and click **Done**. Pick an agent. Its source appears under the name and in the conversation header. The agent menu lets you set a personal alias, pin it, hide it or remove it from chat. A waiting question stays visible within the current filter.
4. Choose **New personal group** to combine agents across systems. Select that group in the filter to edit its membership, rename it or delete it. These changes affect only your roster.
5. **Disconnect** ends the desk's connection without stopping remote sessions. It removes the saved credential locally. Retire the token separately at its issuer. Reconnecting creates a new reference. Previous group memberships and queued messages do not transfer automatically.

Closing the browser leaves the preview server running. **Stop Tether** stops this preview server only. Keep the folder together while it runs. The preview starts with no fleet credentials or demo agents. It does not install, register or deploy an agent. There is no Registry, Exo or Messaging dependency.

## Development

The source is a local integration scaffold against the multi-source Agent Chat checkout. Build with `./build.sh /path/to/manifold-modules` from this folder. Use Go matching the collection, Node 24 and npm. The script reads the collection's Surface pin, builds the SDK packages, installs the required public registry components and generates the app using Manifold v0.1.0. The generated app and local Go replacement stay in the ignored `.build` directory. An existing directory of matching SDK tarballs can be supplied as `SURFACE_PACKS`. The resulting binary is `.build/tether-desk`. Run `./package.sh` to include the desktop launchers.

With Chromium at `CHROME` and Playwright Core installed or its ESM entry at `PLAYWRIGHT`, run `node smoke.mjs` and `node smoke.mjs --runtime`. Both use temporary accounts, local databases and ephemeral ports. The first deliberately collides agent, session and conversation IDs on two fixture services. The second starts two instances of this checkout's Tether supervisor against separate data directories and uses the project's simulated ACP adapter. It checks launch, messaging, history, reload and disconnect. Neither requires live accounts.

Before distributing a release, pin the reviewed published module collection and SDK in a normal app build, replace the preview credential handling with the deployment's secret store, and rehearse runtime upgrades and rollback separately. No legacy data is migrated by this build.
