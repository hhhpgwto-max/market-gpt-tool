import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { inWindow, probe } from "./worker.mjs";

const monday = Date.parse("2026-12-14T08:45:00+08:00");
const day = 86400000;
const valid = { ok: true, name: "market-gpt-tool", service_status: "up",
  ok_scope: "service_process_and_protocol_entrypoint_only" };

test("one UTC cron, no inbound route or binding, 81 weekday probes", () => {
  const config = JSON.parse(readFileSync(new URL("wrangler.jsonc", import.meta.url)));
  assert.deepEqual(config.triggers.crons, ["*/5 0-7 * * MON-FRI"]);
  assert.equal(config.workers_dev, false);
  assert.equal(config.preview_urls, false);
  for (const key of ["routes", "route", "kv_namespaces", "d1_databases", "services"]) {
    assert.equal(config[key], undefined);
  }
  for (let i = 0; i < 7; ++i) {
    const slots = Array.from({length: 96}, (_, j) => monday + day*i + (j-9)*300000);
    assert.equal(slots.filter(inWindow).length, i < 5 ? 81 : 0);
  }
});

test("never wake on a delayed, out-of-window or weekend event", async () => {
  for (const [due, now] of [[monday, monday+300000], [monday-1, monday],
    [monday+404*60000, monday+405*60000], [monday-day, monday-day]]) {
    let calls = 0;
    assert.equal((await probe(due, now, () => ++calls)).status, "skipped");
    assert.equal(calls, 0);
  }
});

test("ready is only a validated process response; never redirect or touch market data", async () => {
  const result = await probe(monday, monday, async (url, init) => {
    assert.equal(url, "https://market-gpt-tool.onrender.com/health");
    assert.equal(init.redirect, "error");
    assert.equal(init.method, "GET");
    return Response.json(valid);
  });
  assert.equal(result.status, "ready");
  for (const reply of [new Response("loading"), new Response("x".repeat(131073)),
    Response.json({...valid, name: "wrong"}), Response.json(valid, {status: 503})]) {
    assert.equal((await probe(monday, monday, async () => reply)).status, "failed");
  }
  assert.equal((await probe(monday, monday, async () => {throw Error("offline");})).status, "failed");
});
