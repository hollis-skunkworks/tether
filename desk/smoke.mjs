// Exercise the built, signed-in desk in a disposable profile with duplicate
// IDs on two independent loopback services. No fleet or provider calls.
import assert from "node:assert/strict"
import { execFileSync, spawn } from "node:child_process"
import { randomUUID } from "node:crypto"
import { once } from "node:events"
import { mkdtempSync, rmSync } from "node:fs"
import { createServer } from "node:http"
import { tmpdir } from "node:os"
import { join, resolve } from "node:path"
import { setTimeout as delay } from "node:timers/promises"
const { chromium } = await import(process.env.PLAYWRIGHT || "playwright-core")
import { buildRuntime, startRuntime } from "./runtime-fixture.mjs"
const runtime = process.argv.includes("--runtime")
const binary = resolve(".build/tether-desk")
const dir = mkdtempSync(join(tmpdir(), "tether-preview-"))
const listen = async (server) => {
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  return "http://127.0.0.1:" + server.address().port
}
const fixtures = []
const mock = async (name) => {
  const token = randomUUID()
  const seen = []
  const violations = []
  const server = createServer((req, res) => {
    if (req.headers.authorization !== "Bearer " + token || req.headers.cookie) violations.push(req.url)
    seen.push(req.method + " " + req.url)
    const ok = (value) => {
      res.setHeader("content-type", "application/json")
      res.end(JSON.stringify(value))
    }
    if (req.url === "/seats")
      return ok({
        host: "same",
        seats: [
          {
            seat: "dev",
            name: "Builder",
            shape: "continuity",
            sessions: [
              {
                id: "shared",
                seat: "dev",
                state: "idle",
                conversation_id: "thread",
                created_at: "2026-01-01T00:00:00Z",
              },
            ],
          },
        ],
      })
    if (req.url === "/approvals") return ok({ approvals: [] })
    if (req.url === "/chat/v1/agents/shared/conversation")
      return ok({ conversation_id: "thread", head: 0, agent: "shared", state: "idle" })
    if (req.url === "/chat/v1/conversations/thread/attachments")
      return ok({ id: "attachment", role: "writer" })
    if (req.url.startsWith("/chat/v1/conversations/thread/history")) return ok({ events: [], messages: [] })
    if (req.url.startsWith("/chat/v1/conversations/thread/events")) {
      res.writeHead(200, { "Content-Type": "text/event-stream" })
      res.write(": connected\n\n")
      return
    }
    if (req.url === "/sessions/shared/usage") return ok({ turns: 0 })
    res.writeHead(404)
    res.end("{}")
  })
  const url = await listen(server)
  const fixture = {
    name,
    url,
    token,
    seen,
    violations,
    close: () => {
      server.closeAllConnections()
      server.close()
    },
  }
  fixtures.push(fixture)
  return fixture
}
let proc, browser, page
const errors = []
try {
  if (runtime) {
    buildRuntime()
    for (const name of ["Workshop", "Laptop"]) fixtures.push(await startRuntime(dir, name, listen))
  } else {
    await mock("Workshop")
    await mock("Laptop")
  }
  const [left, right] = fixtures
  const probe = createServer()
  const base = await listen(probe)
  await new Promise((resolve) => probe.close(resolve))
  const options = {
    cwd: dir,
    env: {
      HOME: dir,
      XDG_DATA_HOME: dir,
      XDG_CONFIG_HOME: dir,
      TETHER_DESK_ADDR: base.slice(7),
      TETHER_DESK_DATA_DIR: dir,
      PATH: process.env.PATH,
    },
  }
  const setup = execFileSync(binary, ["identity", "setup-link", "--url", base], {
    ...options,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).match(/http:\/\/127\.0\.0\.1:\d+\/setup#t=[^\s]+/)?.[0]
  assert.ok(setup, "Expected a one-time link")
  proc = spawn(binary, ["serve"], { ...options, stdio: "ignore" })
  for (let i = 0; i < 160; ++i) {
    if (
      await fetch(base + "/api/setup").then(
        (r) => r.ok,
        () => false,
      )
    )
      break
    assert.equal(proc.exitCode, null, "desk stopped unexpectedly")
    await delay(100)
  }
  browser = await chromium.launch({ executablePath: process.env.CHROME })
  page = await browser.newPage({ viewport: { width: 1440, height: 940 } })
  page.setDefaultTimeout(5500)
  page.on("pageerror", (e) => errors.push(e.message))
  await page.goto(setup)
  const password = randomUUID()
  await page.fill("#setup-display", "Preview")
  await page.fill("#setup-username", "preview")
  await page.fill("#setup-password", password)
  await page.fill("#setup-again", password)
  const button = (name) => page.getByRole("button", { name, exact: true })
  await button("Create account and sign in").click()
  const dialog = page.getByRole("dialog").last()
  for (const source of fixtures) {
    await button("Connections").click()
    await button("Agent service").click()
    await dialog.getByLabel("Name", { exact: true }).fill(source.name)
    await dialog.getByLabel("Service URL").fill(source.url)
    await dialog.getByLabel("Access token (optional)").fill(source.token)
    await button("Connect").click()
    await button("Add to chat — Builder · " + source.name).click()
    await button("Remove from chat — Builder · " + source.name).waitFor()
    await button("Done").click()
  }
  await button("New personal group").click()
  await dialog.getByLabel("Group name").fill("Infra")
  await dialog.getByText("Builder · Workshop", { exact: true }).click()
  await dialog.getByText("Builder · Laptop", { exact: true }).click()
  await button("Save group").click()
  await button("Filter agents — Infra").waitFor()
  await page.reload()
  await button("Filter agents — All sources").click()
  await page.getByText("Infra · 2", { exact: true }).click()
  await button("Edit group").click()
  assert.equal(await dialog.getByRole("checkbox", { checked: true }).count(), 2)
  await button("Cancel").click()
  const row = (name) =>
    page.getByRole("button").filter({ hasText: "Builder" }).filter({ hasText: name }).last()
  if (runtime) {
    const say = async (source, msg) => {
      await row(source.name).click()
      // Session creation and the desk selection are asynchronous. The old
      // composer can still be present until the new thread is selected.
      await page.getByText("Builder · " + source.name, { exact: true }).waitFor()
      const input = page.locator('textarea[aria-label="Message"]')
      await input.fill(msg)
      await input.press("Enter")
      await page.getByText(msg, { exact: true }).first().waitFor()
      await page.getByText("Hi there", { exact: true }).first().waitFor({ timeout: 10000 })
      assert.equal((await source.sessions()).length, 1)
    }
    await say(left, "Only workshop")
    assert.equal((await right.sessions()).length, 0)
    await say(right, "Only laptop")
    assert.equal(await page.getByText("Only workshop", { exact: true }).count(), 0)
    await page.reload()
    await page.getByText("Only laptop", { exact: true }).first().waitFor()
    await row(left.name).click()
    await page.getByText("Only workshop", { exact: true }).first().waitFor()
    assert.equal(await page.getByText("Only laptop", { exact: true }).count(), 0)
    if (process.env.PREVIEW_SCREENSHOT) await page.screenshot({ path: process.env.PREVIEW_SCREENSHOT })
  } else {
    await row(left.name).click()
    await page.waitForTimeout(500)
    assert(
      left.seen.includes("POST /chat/v1/agents/shared/conversation"),
      "missing conversation on first host",
    )
    assert(!right.seen.some((s) => s.includes("/conversation")), "wrong conversation opened")
    await row(right.name).click()
    await page.waitForTimeout(500)
    assert(
      right.seen.includes("POST /chat/v1/agents/shared/conversation"),
      "missing conversation on second host",
    )
  }
  await button("Connections").click()
  await dialog.getByText("Workshop · online").locator("..").getByRole("button").click()
  await button("Confirm disconnect").click()
  await dialog.getByText("Workshop · online").waitFor({ state: "hidden" })
  await button("Done").click()
  await row(right.name).waitFor()
  assert.equal(await row(left.name).count(), 0)
  if (runtime) {
    assert.equal((await left.sessions()).length, 1)
    await row(right.name).click()
    await page.getByText("Only laptop", { exact: true }).first().waitFor()
    console.log("PASS real Tether services with simulated ACP, distinct histories and reconnect")
  } else
    for (const service of fixtures) {
      assert.deepEqual(service.violations, [])
      assert(!service.seen.some((s) => s.includes("PATCH") || s.includes("/stop")))
    }
  assert.deepEqual(errors, [])
  console.log(
    "PASS owner setup, two authenticated sources, duplicate IDs, private group after reload, separate conversations and disconnect",
  )
} catch (err) {
  if (page)
    console.error(
      (
        await page
          .locator("body")
          .innerText()
          .catch(() => "")
      ).slice(0, 650),
    )
  console.error(errors.slice(0, 5))
  console.error(fixtures.map((s) => s.seen?.slice(-7)))
  console.error(err.message.replace(/setup_[\w-]+/g, "[redacted]").slice(0, 600))
  process.exitCode = 1
} finally {
  await browser?.close()
  if (proc && proc.exitCode === null) {
    const closed = once(proc, "exit")
    proc.kill("SIGTERM")
    await closed
  }
  for (const service of fixtures) await service.close()
  rmSync(dir, { recursive: true })
}
