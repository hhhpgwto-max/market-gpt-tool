// Standalone scheduled worker: no inbound HTTP, credentials or storage bindings.
const HEALTH = "https://market-gpt-tool.onrender.com/health";
const LIMIT = 131072;

export function inWindow(ms) {
  const at = new Date(ms + 8 * 3600000);
  const minute = at.getUTCHours() * 60 + at.getUTCMinutes();
  return at.getUTCDay() >= 1 && at.getUTCDay() <= 5 && minute >= 525 && minute < 930;
}

async function healthy(response) {
  if (response.status !== 200 || !response.body ||
      Number(response.headers.get("content-length")) > LIMIT) return false;
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let size = 0;
  let text = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.byteLength;
    if (size > LIMIT) {
      await reader.cancel();
      return false;
    }
    text += decoder.decode(value, { stream: true });
  }
  const data = JSON.parse(text + decoder.decode());
  return data?.ok === true && data.name === "market-gpt-tool" &&
    data.service_status === "up" && data.ok_scope === "service_process_and_protocol_entrypoint_only";
}

export async function probe(scheduledTime, now, request) {
  const lag = now - scheduledTime;
  if (!inWindow(scheduledTime) || !inWindow(now)) return { status: "skipped", reason: "outside_window" };
  if (lag < -60000 || lag >= 300000) return { status: "skipped", reason: "missed_slot" };
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 70000);
  try {
    const response = await request(HEALTH, {
      redirect: "error", method: "GET", cache: "no-store",
      headers: { Accept: "application/json", "User-Agent": "Sentinel-Prewarm/2" },
      signal: controller.signal,
    });
    return await healthy(response) ? { status: "ready" } : { status: "failed", reason: "unexpected_health" };
  } catch {
    return { status: "failed", reason: controller.signal.aborted ? "timeout" : "probe_error" };
  } finally {
    clearTimeout(timer);
  }
}

export default {
  async scheduled(event) {
    // The next slot is the bounded retry. Do not let delayed retries accumulate.
    event.noRetry();
    const start = Date.now();
    const result = await probe(event.scheduledTime, start, fetch);
    console.log(JSON.stringify({
      ...result, scheduled_at: event.scheduledTime, started_at: start,
      duration_ms: Date.now() - start, scope: "service_process_only",
    }));
    if (result.status === "failed") throw new Error("Sentinel process health check failed");
  },
};
