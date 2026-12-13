// Local end-to-end fixture. Use Tether's test adapter exclusively.
import { execFileSync, spawn } from "node:child_process"
import { randomUUID } from "node:crypto"
import { once } from "node:events"
import { mkdirSync, writeFileSync } from "node:fs"
import { createServer } from "node:http"
import { join, resolve } from "node:path"
import { setTimeout as delay } from "node:timers/promises"

export function buildRuntime() {
  const options = { cwd: resolve(".."), env: { ...process.env, GOWORK: "off" } }
  execFileSync("go", ["build", "-o", "desk/.build/runner", "./cmd/tether"], options)
  execFileSync("go", ["test", "-c", "-o", "desk/.build/adapter", "./internal/host"], options)
}

export async function startRuntime(dir, name, listen) {
  const root = join(dir, name)
  const probe = createServer()
  const url = await listen(probe)
  await new Promise((done) => probe.close(done))
  const boot = join(root, "boot", "dev")
  mkdirSync(boot, { recursive: true })
  writeFileSync(
    join(boot, "launch.json"),
    JSON.stringify({
      schema: "seat-launch/0",
      seat: "dev",
      name: "Builder",
      shape: "continuity",
      runtime: "codex",
      acp: { adapter: "codex", protocol: 1 },
      env: { SEATHOST_FAKE_ACP: "1" },
    }),
  )
  const config = join(root, "fixture.json")
  writeFileSync(
    config,
    JSON.stringify({
      tether: {
        boot_root: join(root, "boot"),
        root: join(root, "data"),
        shim_dir: join(root, "shims"),
        agents_outlive_host: false,
        adapters: { codex: [resolve(".build/adapter"), "-test.run=^$"] },
      },
      database: {
        sqlite: { path: join(root, "identity.db") },
        stores: { chat: { driver: "sqlite", sqlite: { path: join(root, "chat.db") } } },
      },
      httphost: { addr: url.slice(7) },
      identity: { setup: "http", bcrypt_cost: 4, key_file: join(root, "identity.key") },
      auth: { mode: "enforce" },
    }),
  )
  const proc = spawn(resolve(".build/runner"), ["serve"], {
    cwd: root,
    env: { PATH: process.env.PATH, HOME: root, SUBSTRATE_CONFIG: config },
    stdio: "ignore",
  })
  const close = async () => {
    if (proc.exitCode !== null || proc.signalCode) return
    const stopped = once(proc, "exit")
    proc.kill("SIGTERM")
    await stopped
  }
  try {
    for (let i = 0; i < 160; ++i) {
      if (
        await fetch(url + "/healthz").then(
          (r) => r.ok,
          () => false,
        )
      )
        break
      if (proc.exitCode !== null) throw new Error("Fixture runtime stopped")
      await delay(75)
    }
    const headers = { "Content-Type": "application/json", Origin: url, "X-Requested-With": "XMLHttpRequest" }
    const login = await fetch(url + "/api/setup", {
      method: "POST",
      headers,
      body: JSON.stringify({ username: "preview", display_name: "Preview", password: randomUUID() }),
    })
    if (!login.ok) throw new Error("Fixture setup failed " + login.status)
    const cookie = login.headers.get("set-cookie").split(";")[0]
    const key = await fetch(url + "/api/identity/keys", {
      method: "POST",
      headers: { ...headers, Cookie: cookie },
      body: JSON.stringify({ name: "desk", scopes: ["tether.session"] }),
    })
    if (!key.ok) throw new Error("Fixture key failed " + key.status)
    const { key: token } = await key.json()
    const sessions = async () => {
      const response = await fetch(url + "/seats", { headers: { Authorization: "Bearer " + token } })
      const rows = await response.json()
      return rows.seats[0].sessions
    }
    return { name, url, token, sessions, close }
  } catch (err) {
    await close()
    throw err
  }
}
