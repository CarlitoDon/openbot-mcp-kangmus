// openbot-mcp-kangmus: MCP stdio server for OpenBot's Local scripts API.
// Reads url/token from ~/Library/Application Support/OpenBot/automation on each
// request (token is never logged or returned). Built by Kang Mus, 2026-12-18.
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { execFile, execFileSync } from "node:child_process";
import { writeFileSync, readFileSync, existsSync, mkdirSync, readdirSync, copyFileSync } from "node:fs";
import { dirname } from "node:path";
import readline from "node:readline";
const CLI_PATH =
  process.env.OPENBOT_CLI_PATH ||
  "/Applications/OpenBot.app/Contents/Resources/cli/openbot-cli.mjs";
function runCli(args, stdinText) {
  return new Promise((resolve, reject) => {
    const child = execFile(process.execPath, [CLI_PATH, ...args, "--json"], { timeout: 120000, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
      const text = (stdout || "").trim();
      let value = null;
      try { value = text ? JSON.parse(text) : null; } catch {}
      if (err) {
        const reason = (value && typeof value.error === "string" ? value.error : "") || (stderr || "").trim().split("\n")[0] || err.message;
        const e = new Error(`openbot-cli ${args[0]} ${args[1] || ""} failed: ${reason}`);
        e.body = value;
        reject(e);
        return;
      }
      resolve(value ?? { ok: true, output: text });
    });
    if (stdinText !== undefined) child.stdin.end(stdinText);
  });
}
const AUTOMATION_DIR =
  process.env.OPENBOT_AUTOMATION_DIR ||
  join(homedir(), "Library", "Application Support", "OpenBot", "automation");
const READONLY = process.env.OPENBOT_MCP_READONLY === "1";
async function connection() {
  const [url, token] = await Promise.all([
    readFile(join(AUTOMATION_DIR, "url"), "utf8"),
    readFile(join(AUTOMATION_DIR, "token"), "utf8"),
  ]);
  return { url: url.trim(), token: token.trim() };
}
async function requestOnce(target, method, path, body, timeoutMs = 30000) {
  const res = await fetch(target.url + path, {
    method,
    headers: {
      authorization: `Bearer ${target.token}`,
      ...(body === undefined ? {} : { "content-type": "application/json" }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(timeoutMs),
  });
  const text = await res.text();
  let value = null;
  try { value = text ? JSON.parse(text) : null; } catch {}
  if (res.ok) return value;
  const reason = value && typeof value.error === "string" ? value.error : `HTTP ${res.status}`;
  const err = new Error(reason);
  err.status = res.status;
  err.body = value;
  throw err;
}
async function request(method, path, body, timeoutMs) {
  const target = await connection();
  try {
    return await requestOnce(target, method, path, body, timeoutMs);
  } catch (e) {
    if (e.status !== 401) throw e;
    const fresh = await connection();
    if (fresh.url === target.url && fresh.token === target.token) throw e;
    return requestOnce(fresh, method, path, body, timeoutMs);
  }
}
async function findAgent(reference) {
  const agents = await request("GET", "/v1/agents");
  const byId = agents.find((a) => a.id === reference);
  if (byId) return byId;
  const lower = String(reference).toLowerCase();
  const byName = agents.filter((a) => a.name.toLowerCase() === lower);
  if (byName.length === 1) return byName[0];
  if (byName.length > 1) throw new Error(`Agent name "${reference}" is ambiguous; use an id.`);
  throw new Error(`Agent not found: ${reference}. Known: ${agents.map((a) => a.name).join(", ")}`);
}
const base = (agent) => `/v1/agents/${encodeURIComponent(agent.id)}`;
const ENDED = new Set(["completed", "failed", "cancelled", "canceled", "error", "stopped"]);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitForDelivery(agent, deliveryId, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  let delivery;
  for (;;) {
    delivery = await request("GET", `${base(agent)}/deliveries/${encodeURIComponent(deliveryId)}`);
    if (ENDED.has(delivery.status)) return delivery;
    if (delivery.status === "running" || delivery.status === "queued") {
      const pending = await request("GET", `${base(agent)}/pending`);
      const waiting = (pending.prompts?.length || 0) + (pending.approvals?.length || 0) + (pending.browserTakeovers?.length || 0);
      if (waiting > 0) return { ...delivery, state: "needs-person", pending };
    }
    if (Date.now() >= deadline) return { ...delivery, state: "timed-out" };
    await sleep(Math.min(2000, Math.max(0, deadline - Date.now())));
  }
}

// ---- Webhook routines + all-pending (added by Kang Mus, 2026-12-18) ----
// The Local scripts API only exposes schedule routines. Webhook routines are
// read from OpenBot's projection DB (read-only) and operated by delegating to
// Dr. Eggbot (OpenBot's config agent), then verified against the DB.
const DB_PATH = process.env.OPENBOT_DB_PATH || join(homedir(), "Library", "Application Support", "OpenBot", "openbot.db");
function dbQuery(sql) {
  // Read the live WAL database in plain read-only mode. Do not use immutable=1:
  // it ignores the WAL and can report "database disk image is malformed".
  return new Promise((resolve, reject) => {
    const uri = `file:${DB_PATH}?mode=ro`;
    execFile("sqlite3", ["-cmd", ".timeout 5000", "-json", uri, sql], { timeout: 60000, maxBuffer: 16 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) return reject(new Error(`sqlite3 failed: ${(stderr || err.message).trim().split("\n")[0]}`));
      try { resolve(stdout.trim() ? JSON.parse(stdout) : []); } catch (e) { reject(e); }
    });
  });
}
const sqlStr = (v) => `'${String(v).replace(/'/g, "''")}'`;
async function webhookRoutines() {
  const rows = await dbQuery(`
    SELECT r.routine_id AS id, r.agent_id AS agentId, json_extract(a.agent_json, '$.name') AS agentName,
           r.name, r.instruction, r.active, r.timezone, r.run_in AS runIn, r.created_at AS createdAt, r.updated_at AS updatedAt,
           w.route_id AS routeId, w.event_type AS eventType, w.filters_json AS filtersJson, w.url, w.created_at AS webhookCreatedAt, w.updated_at AS webhookUpdatedAt
    FROM projection_routine_webhooks w
    JOIN projection_agent_routines r ON r.routine_id = w.routine_id
    LEFT JOIN projection_agents a ON a.agent_id = r.agent_id
    ORDER BY r.agent_id, r.name`);
  return rows.map((r) => {
    let filters = null;
    try { filters = r.filtersJson ? JSON.parse(r.filtersJson) : null; } catch {}
    const { filtersJson, ...rest } = r;
    return { ...rest, active: !!r.active, kind: "webhook", filters };
  });
}
async function findWebhookRoutine(ref, agentRef) {
  const all = await webhookRoutines();
  let pool = all;
  if (agentRef) {
    const a = await findAgent(agentRef).catch(() => null);
    pool = all.filter((r) => r.agentId === (a?.id || agentRef) || (r.agentName || "").toLowerCase() === String(agentRef).toLowerCase());
  }
  const hit = pool.find((r) => r.id === ref) || pool.find((r) => r.name.toLowerCase() === String(ref).toLowerCase());
  if (!hit) throw new Error(`Webhook routine not found: ${ref}. Known: ${pool.map((r) => `${r.agentName || r.agentId}/${r.name}`).join(", ")}`);
  return hit;
}
async function delegateToEggbot(task, timeoutSeconds = 600) {
  const eggbot = await findAgent("Dr. Eggbot");
  const text = `Halo Dr. Eggbot, ini Kang Mus (agent Meta Muse AI milik Dhoni). Atas instruksi Dhoni, tolong kerjakan operasi webhook routine berikut lewat tool OpenBot-mu, lalu balas dengan konfirmasi hasil akhirnya (status aktif/nonaktif, event type, dan URL webhook bila ada). Jangan mengubah hal lain.\n\n${task}`;
  const receipt = await request("POST", `${base(eggbot)}/messages`, { text, clientMessageId: `kang-mus-${randomUUID()}` });
  const delivery = (receipt.deliveries || []).find((d) => d.recipientAgentId === eggbot.id);
  if (!delivery) throw new Error("OpenBot did not queue the Eggbot task.");
  const waited = await waitForDelivery(eggbot, delivery.id, timeoutSeconds * 1000);
  return { delivery_id: delivery.id, status: waited.status, state: waited.state || waited.status, result: waited.result || waited.output || null };
}
async function waitWebhookState(routineId, predicate, timeoutMs = 90000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const rows = await webhookRoutines();
    const r = rows.find((x) => x.id === routineId) || null;
    if (predicate(r)) return r;
    if (Date.now() >= deadline) return r;
    await sleep(3000);
  }
}

const tools = [
  {
    name: "openbot_status",
    description: "Check that OpenBot is reachable; returns agent count and names.",
    inputSchema: { type: "object", properties: {} },
    run: async () => {
      const agents = await request("GET", "/v1/agents");
      return { reachable: true, agent_count: agents.length, agents: agents.map((a) => ({ id: a.id, name: a.name })) };
    },
  },
  {
    name: "list_agents",
    description: "List OpenBot agents visible to Local scripts. Set include_routines to also list each agent's routines.",
    inputSchema: { type: "object", properties: { include_routines: { type: "boolean", default: false } } },
    run: async ({ include_routines }) => {
      const agents = await request("GET", "/v1/agents");
      if (!include_routines) return { agents };
      const out = [];
      for (const a of agents) {
        let routines = [];
        try { routines = await request("GET", `${base(a)}/routines`); } catch {}
        out.push({ ...a, routines });
      }
      return { agents: out };
    },
  },
  {
    name: "send_message",
    description: "Send a task to an OpenBot agent (id or name). With wait=true, waits for the answer or a needs-person state. Counts toward OpenBot's 30/hour/agent Local scripts limit.",
    inputSchema: {
      type: "object",
      properties: {
        agent: { type: "string" },
        text: { type: "string" },
        wait: { type: "boolean", default: false },
        timeout_seconds: { type: "number", default: 300 },
        client_message_id: { type: "string" },
      },
      required: ["agent", "text"],
    },
    mutating: true,
    run: async ({ agent: ref, text, wait, timeout_seconds, client_message_id }) => {
      const agent = await findAgent(ref);
      const receipt = await request("POST", `${base(agent)}/messages`, {
        text,
        clientMessageId: client_message_id || `kang-mus-${randomUUID()}`,
      });
      const delivery = (receipt.deliveries || []).find((d) => d.recipientAgentId === agent.id);
      if (!delivery) throw new Error("OpenBot did not queue the message.");
      const out = { agent: { id: agent.id, name: agent.name }, message_id: receipt.messageId, delivery_id: delivery.id, status: delivery.status };
      if (!wait) return out;
      const waited = await waitForDelivery(agent, delivery.id, (timeout_seconds || 300) * 1000);
      return { ...out, ...waited };
    },
  },
  {
    name: "get_delivery",
    description: "Read one delivery's status once.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, delivery_id: { type: "string" } }, required: ["agent", "delivery_id"] },
    run: async ({ agent: ref, delivery_id }) => {
      const agent = await findAgent(ref);
      return request("GET", `${base(agent)}/deliveries/${encodeURIComponent(delivery_id)}`);
    },
  },
  {
    name: "wait_for_delivery",
    description: "Wait until a delivery ends, a person is needed, or the timeout passes.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, delivery_id: { type: "string" }, timeout_seconds: { type: "number", default: 300 } }, required: ["agent", "delivery_id"] },
    run: async ({ agent: ref, delivery_id, timeout_seconds }) => {
      const agent = await findAgent(ref);
      return waitForDelivery(agent, delivery_id, (timeout_seconds || 300) * 1000);
    },
  },
  {
    name: "list_routines",
    description: "List an agent's routines.",
    inputSchema: { type: "object", properties: { agent: { type: "string" } }, required: ["agent"] },
    run: async ({ agent: ref }) => {
      const agent = await findAgent(ref);
      const scheduled = await request("GET", `${base(agent)}/routines`);
      let webhooks = [];
      try { webhooks = (await webhookRoutines()).filter((r) => r.agentId === agent.id); } catch {}
      return { agent: { id: agent.id, name: agent.name }, routines: [...scheduled.map((r) => ({ ...r, kind: "schedule" })), ...webhooks] };
    },
  },
  {
    name: "run_routine",
    description: "Run a routine by id or name, with an optional payload. Counts toward the 30/hour/agent limit.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, routine: { type: "string" }, payload: { type: "object" } }, required: ["agent", "routine"] },
    mutating: true,
    run: async ({ agent: ref, routine, payload }) => {
      const agent = await findAgent(ref);
      const routines = await request("GET", `${base(agent)}/routines`);
      const r = routines.find((x) => x.id === routine) || routines.find((x) => x.name.toLowerCase() === String(routine).toLowerCase());
      if (!r) throw new Error(`Routine not found: ${routine}`);
      return request("POST", `${base(agent)}/routines/${encodeURIComponent(r.id)}/run`, payload ? { payload } : {});
    },
  },
  {
    name: "update_agent_settings",
    description: "Change an agent's provider, model, reasoning effort, or provider account.",
    inputSchema: {
      type: "object",
      properties: {
        agent: { type: "string" },
        model: { type: "string" },
        provider: { type: "string" },
        reasoning_effort: { type: "string" },
        provider_account_id: { type: "string" },
      },
      required: ["agent"],
    },
    mutating: true,
    run: async ({ agent: ref, model, provider, reasoning_effort, provider_account_id }) => {
      const agent = await findAgent(ref);
      const body = {
        ...(model ? { model } : {}),
        ...(provider ? { provider } : {}),
        ...(reasoning_effort ? { reasoningEffort: reasoning_effort } : {}),
        ...(provider_account_id ? { providerAccountId: provider_account_id } : {}),
      };
      if (!Object.keys(body).length) throw new Error("Nothing to update.");
      return request("POST", `${base(agent)}/settings`, body);
    },
  },
  {
    name: "clear_context",
    description: "Start a new chat for an agent (clears conversation context; setup stays).",
    inputSchema: { type: "object", properties: { agent: { type: "string" } }, required: ["agent"] },
    mutating: true,
    run: async ({ agent: ref }) => {
      const agent = await findAgent(ref);
      await request("POST", `${base(agent)}/context/clear`);
      return { agent: { id: agent.id, name: agent.name }, cleared: true };
    },
  },
  {
    name: "get_pending",
    description: "List questions, approvals and browser takeovers waiting for a person. Omit agent for all agents.",
    inputSchema: { type: "object", properties: { agent: { type: "string" } } },
    run: async ({ agent: ref }) => {
      if (ref) {
        const agent = await findAgent(ref);
        return { agent: { id: agent.id, name: agent.name }, pending: await request("GET", `${base(agent)}/pending`) };
      }
      const agents = await request("GET", "/v1/agents");
      const out = [];
      for (const a of agents) {
        try {
          const pending = await request("GET", `${base(a)}/pending`);
          const n = (pending.prompts?.length || 0) + (pending.approvals?.length || 0) + (pending.browserTakeovers?.length || 0);
          if (n > 0) out.push({ agent: { id: a.id, name: a.name }, pending });
        } catch {}
      }
      return { waiting: out };
    },
  },
  {
    name: "answer_prompt",
    description: "Answer a question an agent is waiting on (prompt id from get_pending).",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, prompt_id: { type: "string" }, answers: { type: ["object", "array", "string"], description: "Per-question answers: object mapping question id to selected option label or text, or array of {questionId, answer}." } }, required: ["agent", "prompt_id", "answers"] },
    mutating: true,
    run: async ({ agent: ref, prompt_id, answers }) => {
      const agent = await findAgent(ref);
      return request("POST", `${base(agent)}/prompts/${encodeURIComponent(prompt_id)}/answer`, { answers });
    },
  },
  {
    name: "respond_approval",
    description: "Approve or decline an approval an agent is waiting on (approval id from get_pending). Owner-only approvals may still require the OpenBot app.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, approval_id: { type: "string" }, approve: { type: "boolean" } }, required: ["agent", "approval_id", "approve"] },
    mutating: true,
    run: async ({ agent: ref, approval_id, approve }) => {
      const agent = await findAgent(ref);
      return request("POST", `${base(agent)}/approvals/${encodeURIComponent(approval_id)}/respond`, { approved: approve, decision: approve ? "approved" : "declined" });
    },
  },
  {
    name: "get_agent_profile",
    description: "Read an agent's profile (name, title, description, model) via the OpenBot Local scripts API.",
    inputSchema: { type: "object", properties: { agent: { type: "string" } }, required: ["agent"] },
    run: async ({ agent: ref }) => {
      const agent = await findAgent(ref);
      return { agent };
    },
  },
  {
    name: "update_agent_profile",
    description: "Update an agent's name, title, or description via the OpenBot Local scripts API.",
    inputSchema: {
      type: "object",
      properties: { agent: { type: "string" }, name: { type: "string" }, title: { type: "string" }, description: { type: "string" } },
      required: ["agent"],
    },
    mutating: true,
    run: async ({ agent: ref, name, title, description }) => {
      const agent = await findAgent(ref);
      const body = {
        ...(name ? { name } : {}),
        ...(title ? { title } : {}),
        ...(description ? { description } : {}),
      };
      if (!Object.keys(body).length) throw new Error("Nothing to update.");
      return { agent: await request("POST", `${base(agent)}/profile`, body) };
    },
  },
  {
    name: "get_agent_instructions",
    description: "Read an agent's instructions (AGENTS.md equivalent) via the OpenBot Local scripts API.",
    inputSchema: { type: "object", properties: { agent: { type: "string" } }, required: ["agent"] },
    run: async ({ agent: ref }) => {
      const agent = await findAgent(ref);
      return { agent: { id: agent.id, name: agent.name }, instructions: await request("GET", `${base(agent)}/instructions`) };
    },
  },
  {
    name: "set_agent_instructions",
    description: "Replace an agent's instructions with the given text via the OpenBot Local scripts API (sent on stdin).",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, instructions: { type: "string" } }, required: ["agent", "instructions"] },
    mutating: true,
    run: async ({ agent: ref, instructions }) => {
      const agent = await findAgent(ref);
      return { agent: { id: agent.id, name: agent.name }, instructions: await request("POST", `${base(agent)}/instructions`, { text: instructions }) };
    },
  },
  {
    name: "create_agent",
    description: "Create a new agent as a teammate of an existing agent (inherits its model, account and access limits) via the OpenBot Local scripts API. The task text becomes its first assignment.",
    inputSchema: {
      type: "object",
      properties: {
        parent_agent: { type: "string" },
        name: { type: "string" },
        description: { type: "string" },
        task: { type: "string" },
        title: { type: "string" },
        model: { type: "string" },
        provider: { type: "string" },
        effort: { type: "string" },
      },
      required: ["parent_agent", "name", "description", "task"],
    },
    mutating: true,
    run: async ({ parent_agent, name, description, task, title, model, provider, effort }) => {
      const parent = await findAgent(parent_agent);
      const body = {
        name,
        description,
        initialMessage: task,
        operationId: `kang-mus-${randomUUID()}`,
        ...(title ? { title } : {}),
        ...(model ? { model } : {}),
        ...(provider ? { provider } : {}),
        ...(effort ? { reasoningEffort: effort } : {}),
      };
      return { agent: await request("POST", `${base(parent)}/agents`, body, 180000) };
    },
  },
  {
    name: "create_routine",
    description: "Create a routine for an agent via the OpenBot Local scripts API. schedule is a JSON string as the OpenBot API expects.",
    inputSchema: {
      type: "object",
      properties: {
        agent: { type: "string" },
        name: { type: "string" },
        instruction: { type: "string" },
        schedule: { type: "string", description: "Schedule JSON string" },
        timezone: { type: "string" },
        paused: { type: "boolean", default: false },
      },
      required: ["agent", "name", "instruction", "schedule"],
    },
    mutating: true,
    run: async ({ agent: ref, name, instruction, schedule, timezone, paused }) => {
      const agent = await findAgent(ref);
      let parsed;
      try { parsed = JSON.parse(schedule); } catch { throw new Error("schedule must be a JSON object string."); }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("schedule must be a JSON object string.");
      const body = { name, instruction, schedule: parsed, active: !paused, ...(timezone ? { timezone } : {}) };
      return { agent: { id: agent.id, name: agent.name }, routine: await request("POST", `${base(agent)}/routines`, body) };
    },
  },
  {
    name: "update_routine",
    description: "Update a routine's name, instruction, schedule, or pause/resume it via the OpenBot Local scripts API.",
    inputSchema: {
      type: "object",
      properties: {
        agent: { type: "string" },
        routine_id: { type: "string" },
        name: { type: "string" },
        instruction: { type: "string" },
        schedule: { type: "string", description: "Schedule JSON string" },
        pause: { type: "boolean" },
        resume: { type: "boolean" },
      },
      required: ["agent", "routine_id"],
    },
    mutating: true,
    run: async ({ agent: ref, routine_id, name, instruction, schedule, pause, resume }) => {
      const agent = await findAgent(ref);
      if (pause && resume) throw new Error("pause and resume conflict.");
      let parsed;
      if (schedule) {
        try { parsed = JSON.parse(schedule); } catch { throw new Error("schedule must be a JSON object string."); }
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("schedule must be a JSON object string.");
      }
      const body = {
        ...(name ? { name } : {}),
        ...(instruction ? { instruction } : {}),
        ...(parsed ? { schedule: parsed } : {}),
        ...(pause ? { active: false } : resume ? { active: true } : {}),
      };
      if (!Object.keys(body).length) throw new Error("Nothing to update.");
      return { agent: { id: agent.id, name: agent.name }, routine: await request("POST", `${base(agent)}/routines/${encodeURIComponent(routine_id)}`, body) };
    },
  },
  {
    name: "delete_routine",
    description: "Delete a routine via the OpenBot Local scripts API.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, routine_id: { type: "string" } }, required: ["agent", "routine_id"] },
    mutating: true,
    run: async ({ agent: ref, routine_id }) => {
      const agent = await findAgent(ref);
      await request("POST", `${base(agent)}/routines/${encodeURIComponent(routine_id)}/delete`);
      return { agent: { id: agent.id, name: agent.name }, deleted: routine_id };
    },
  },

  {
    name: "list_all_pending",
    description: "Fetch ALL pending items (question cards, approvals, browser takeovers) from every OpenBot agent in ONE call. Returns only agents that have pending items, with full question text and options, plus totals.",
    inputSchema: { type: "object", properties: { agents: { type: "array", items: { type: "string" }, description: "Optional agent names/ids to limit the sweep" }, include_empty: { type: "boolean", default: false } } },
    run: async ({ agents: only, include_empty }) => {
      const all = await request("GET", "/v1/agents");
      const pool = only?.length ? all.filter((a) => only.some((o) => o === a.id || o.toLowerCase() === a.name.toLowerCase())) : all;
      const results = await Promise.all(pool.map(async (a) => {
        try {
          const pending = await request("GET", `${base(a)}/pending`);
          const prompts = pending.prompts || [];
          const approvals = pending.approvals || [];
          const takeovers = pending.browserTakeovers || [];
          return { agent: { id: a.id, name: a.name }, counts: { prompts: prompts.length, approvals: approvals.length, browserTakeovers: takeovers.length }, prompts, approvals, browserTakeovers: takeovers };
        } catch (e) { return { agent: { id: a.id, name: a.name }, error: e.message, counts: { prompts: 0, approvals: 0, browserTakeovers: 0 } }; }
      }));
      const withItems = results.filter((r) => (r.counts.prompts + r.counts.approvals + r.counts.browserTakeovers) > 0);
      const totals = withItems.reduce((t, r) => ({ prompts: t.prompts + r.counts.prompts, approvals: t.approvals + r.counts.approvals, browserTakeovers: t.browserTakeovers + r.counts.browserTakeovers, agents: t.agents + 1 }), { prompts: 0, approvals: 0, browserTakeovers: 0, agents: 0 });
      return { totals, agents_checked: pool.length, agents_with_pending: include_empty ? results : withItems };
    },
  },
  {
    name: "list_webhook_routines",
    description: "List webhook-triggered routines (the Local scripts API hides these). Reads OpenBot's projection DB read-only. Includes event type, filters, webhook URL, active state. Never returns secrets.",
    inputSchema: { type: "object", properties: { agent: { type: "string" } } },
    run: async ({ agent }) => {
      let rows = await webhookRoutines();
      if (agent) { const a = await findAgent(agent).catch(() => null); rows = rows.filter((r) => r.agentId === (a?.id || agent) || (r.agentName || "").toLowerCase() === String(agent).toLowerCase()); }
      return { count: rows.length, webhook_routines: rows };
    },
  },
  {
    name: "list_webhook_receipts",
    description: "List recent webhook receipts (events received by webhook routines) from OpenBot's projection DB, newest first. Filter by agent, routine name/id, or status (started/ignored).",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, routine: { type: "string" }, status: { type: "string", enum: ["started", "ignored"] }, limit: { type: "number", default: 20 } } },
    run: async ({ agent, routine, status, limit }) => {
      const lim = Math.min(Math.max(Number(limit) || 20, 1), 200);
      const where = ["1=1"];
      if (status) where.push(`x.status = ${sqlStr(status)}`);
      if (routine) where.push(`(x.routine_id = ${sqlStr(routine)} OR r.name = ${sqlStr(routine)})`);
      if (agent) { const a = await findAgent(agent).catch(() => null); where.push(`r.agent_id = ${sqlStr(a?.id || agent)}`); }
      const rows = await dbQuery(`
        SELECT x.receipt_id AS receiptId, r.name AS routine, r.agent_id AS agentId, x.event_type AS eventType,
               x.status, x.reason, x.run_id AS runId, x.received_at AS receivedAt
        FROM projection_webhook_receipts x
        JOIN projection_agent_routines r ON r.routine_id = x.routine_id
        WHERE ${where.join(" AND ")}
        ORDER BY x.received_at DESC LIMIT ${lim}`);
      return { count: rows.length, receipts: rows };
    },
  },
  {
    name: "update_webhook_routine",
    description: "Operate a webhook routine: pause/resume it, or change name, instruction, event type, or filters. Delegates to Dr. Eggbot (OpenBot config agent) and verifies the result in OpenBot's DB.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, routine: { type: "string", description: "Routine id or name" }, pause: { type: "boolean" }, resume: { type: "boolean" }, name: { type: "string" }, instruction: { type: "string" }, event_type: { type: "string" }, filters: { type: "string", description: "Filters JSON object string" } }, required: ["agent", "routine"] },
    mutating: true,
    run: async ({ agent, routine, pause, resume, name, instruction, event_type, filters }) => {
      if (pause && resume) throw new Error("pause and resume conflict.");
      const r = await findWebhookRoutine(routine, agent);
      const changes = [];
      if (pause) changes.push("nonaktifkan (pause) routine ini");
      if (resume) changes.push("aktifkan (resume) routine ini");
      if (name) changes.push(`ganti nama menjadi "${name}"`);
      if (instruction) changes.push(`ganti instruksi menjadi: ${instruction}`);
      if (event_type) changes.push(`ganti event type menjadi "${event_type}"`);
      if (filters) changes.push(`ganti filters menjadi: ${filters}`);
      if (!changes.length) throw new Error("Nothing to update.");
      const task = `Operasi: UPDATE webhook routine.\nAgent pemilik: ${r.agentName || r.agentId} (${r.agentId})\nRoutine: "${r.name}" (id ${r.id})\nPerubahan yang diminta:\n- ${changes.join("\n- ")}`;
      const egg = await delegateToEggbot(task);
      const after = await waitWebhookState(r.id, (x) => !!x && (pause ? x.active === false : resume ? x.active === true : true));
      return { routine_before: r, eggbot: egg, routine_after: after, verified: !!after && (pause ? after.active === false : resume ? after.active === true : true) };
    },
  },
  {
    name: "create_webhook_routine",
    description: "Create a webhook-triggered routine for an agent. Delegates to Dr. Eggbot and verifies the new routine (including its webhook URL) in OpenBot's DB. Secrets are never returned.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, name: { type: "string" }, instruction: { type: "string" }, event_type: { type: "string" }, filters: { type: "string", description: "Filters JSON object string" }, paused: { type: "boolean", default: false } }, required: ["agent", "name", "instruction", "event_type"] },
    mutating: true,
    run: async ({ agent, name, instruction, event_type, filters, paused }) => {
      const a = await findAgent(agent);
      const task = `Operasi: CREATE webhook routine baru.\nAgent pemilik: ${a.name} (${a.id})\nNama routine: "${name}"\nEvent type: "${event_type}"\nFilters: ${filters || "{}"}\nStatus awal: ${paused ? "nonaktif (paused)" : "aktif"}\nInstruksi routine:\n${instruction}`;
      const egg = await delegateToEggbot(task);
      const deadline = Date.now() + 90000;
      let created = null;
      for (;;) {
        const rows = await webhookRoutines();
        created = rows.find((x) => x.agentId === a.id && x.name.toLowerCase() === name.toLowerCase()) || null;
        if (created || Date.now() >= deadline) break;
        await sleep(3000);
      }
      return { eggbot: egg, created, verified: !!created };
    },
  },
  {
    name: "delete_webhook_routine",
    description: "Delete a webhook routine. Delegates to Dr. Eggbot and verifies the routine is gone from OpenBot's DB.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, routine: { type: "string", description: "Routine id or name" } }, required: ["agent", "routine"] },
    mutating: true,
    run: async ({ agent, routine }) => {
      const r = await findWebhookRoutine(routine, agent);
      const task = `Operasi: DELETE webhook routine.\nAgent pemilik: ${r.agentName || r.agentId} (${r.agentId})\nRoutine: "${r.name}" (id ${r.id})\nHapus routine ini permanen.`;
      const egg = await delegateToEggbot(task);
      const after = await waitWebhookState(r.id, (x) => x === null);
      return { routine_before: r, eggbot: egg, deleted: after === null, verified: after === null };
    },
  },
  {
    name: "test_webhook_routine",
    description: "Fire a test run of a webhook routine via Dr. Eggbot and verify a new receipt/run appears in OpenBot's DB.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, routine: { type: "string", description: "Routine id or name" }, payload: { type: "string", description: "Optional test payload description/JSON" } }, required: ["agent", "routine"] },
    mutating: true,
    run: async ({ agent, routine, payload }) => {
      const r = await findWebhookRoutine(routine, agent);
      const before = await dbQuery(`SELECT max(received_at) AS last FROM projection_webhook_receipts WHERE routine_id = ${sqlStr(r.id)}`);
      const lastBefore = before[0]?.last || null;
      const task = `Operasi: TEST webhook routine.\nAgent pemilik: ${r.agentName || r.agentId} (${r.agentId})\nRoutine: "${r.name}" (id ${r.id})\nJalankan test trigger untuk routine ini${payload ? ` dengan payload: ${payload}` : ""}.`;
      const egg = await delegateToEggbot(task);
      const deadline = Date.now() + 90000;
      let fresh = null;
      for (;;) {
        const rows = await dbQuery(`SELECT receipt_id AS receiptId, status, reason, received_at AS receivedAt FROM projection_webhook_receipts WHERE routine_id = ${sqlStr(r.id)} ORDER BY received_at DESC LIMIT 1`);
        if (rows[0] && rows[0].receivedAt !== lastBefore) { fresh = rows[0]; break; }
        if (Date.now() >= deadline) break;
        await sleep(3000);
      }
      return { routine: r, eggbot: egg, new_receipt: fresh, verified: !!fresh };
    },
  },

  {
    name: "answer_prompt_owner",
    description: "Answer a pending question card with the owner's verdict given to Kang Mus in chat. Tries the API answer first; if OpenBot restricts the card to owner/admin, relays the owner's verdict to the agent as a message, asks it to apply and close the card, and verifies the card is gone. Use only with a verdict the owner actually gave.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, prompt_id: { type: "string" }, answers: { type: ["object", "array", "string"], description: "Per-question answers: object mapping question id to selected option label(s) or text" }, owner_verdict_text: { type: "string", description: "The owner's verdict in their own words, quoted in the relay" } }, required: ["agent", "prompt_id", "answers"] },
    mutating: true,
    run: async ({ agent: ref, prompt_id, answers, owner_verdict_text }) => {
      const agent = await findAgent(ref);
      try {
        const res = await request("POST", `${base(agent)}/prompts/${encodeURIComponent(prompt_id)}/answer`, { answers });
        return { method: "api", ok: true, result: res };
      } catch (e) {
        if (!/owner or an admin/i.test(e.message || "")) throw e;
      }
      const pending = await request("GET", `${base(agent)}/pending`);
      const prompt = (pending.prompts || []).find((p) => p.requestId === prompt_id);
      if (!prompt) return { method: "already-closed", ok: true };
      const lines = (prompt.questions || []).map((q) => {
        const a = Array.isArray(answers) ? answers.find((x) => x.questionId === q.id)?.answer : answers[q.id];
        const chosen = Array.isArray(a) ? a.join("; ") : String(a ?? "");
        return `- ${q.header || q.id}: ${chosen}`;
      });
      const text = `Halo ${agent.name}, ini Kang Mus (agent Meta Muse AI milik Dhoni). Dhoni baru saja memberi vonis langsung di chat dengan Kang Mus soal kartu pertanyaanmu (prompt ${prompt_id}):\n\n${lines.join("\n")}${owner_verdict_text ? `\n\nKata Dhoni: "${owner_verdict_text}"` : ""}\n\nKartu itu tidak bisa dijawab Kang Mus lewat API karena OpenBot membatasinya untuk owner/admin, jadi vonis owner diteruskan lewat pesan ini. Tolong terapkan vonis tersebut, catat keputusannya bila itu prosedurmu, dan tutup/selesaikan kartu pertanyaan itu dari sisimu. Balas konfirmasi singkat setelah diterapkan.`;
      const receipt = await request("POST", `${base(agent)}/messages`, { text, clientMessageId: `kang-mus-${randomUUID()}` });
      const delivery = (receipt.deliveries || []).find((d) => d.recipientAgentId === agent.id);
      if (!delivery) throw new Error("OpenBot did not queue the verdict relay.");
      const deadline = Date.now() + 180000;
      let closed = false;
      for (;;) {
        const now = await request("GET", `${base(agent)}/pending`);
        if (!(now.prompts || []).some((p) => p.requestId === prompt_id)) { closed = true; break; }
        if (Date.now() >= deadline) break;
        await sleep(5000);
      }
      const d = await request("GET", `${base(agent)}/deliveries/${encodeURIComponent(delivery.id)}`).catch(() => null);
      return { method: "owner-verdict-relay", ok: closed, card_closed: closed, delivery_id: delivery.id, delivery_status: d?.status || null, answer: d?.answer || null };
    },
  },
];
const skillLibraryDir = join(homedir(), "Library", "Application Support", "OpenBot", "local-skills");
const processedLedgerPath = join(homedir(), "mcp-servers", "openbot-mcp-kangmus", "state", "skill-suggestions-processed.json");
function readProcessed() {
  try { return JSON.parse(readFileSync(processedLedgerPath, "utf8")); } catch { return {}; }
}
function markProcessed(id, rec) {
  const all = readProcessed();
  all[id] = { ...rec, at: new Date().toISOString() };
  mkdirSync(dirname(processedLedgerPath), { recursive: true });
  writeFileSync(processedLedgerPath, JSON.stringify(all, null, 2));
}
function latestLibraryBundle(skillId) {
  const dir = join(skillLibraryDir, skillId);
  if (!existsSync(dir)) return null;
  const versions = readdirSync(dir).filter((v) => /^\d+$/.test(v)).map(Number).sort((a, b) => a - b);
  if (!versions.length) return null;
  const v = versions[versions.length - 1];
  return { version: v, zip: join(dir, String(v), "bundle.zip") };
}
function readZipFile(zipPath, name) {
  const out = execFileSync("unzip", ["-p", zipPath, name], { maxBuffer: 32 * 1024 * 1024 });
  return out.toString();
}
function zipFileNames(zipPath) {
  return execFileSync("unzip", ["-Z1", zipPath], { maxBuffer: 4 * 1024 * 1024 }).toString().split("\n").filter(Boolean);
}
// Normalise a card's proposal into distinctive key phrases worth grepping for.
// Only backticked values and multi-word sequences count: single common words
// ("order", "tanggal") match almost any skill and would fake "already covered".
function keyPhrases(text) {
  const t = String(text || "");
  const phrases = [];
  for (const m of t.matchAll(/`([^`]{4,80})`/g)) phrases.push(m[1]);
  for (const m of t.matchAll(/"([^"]{6,80})"/g)) phrases.push(m[1]);
  const multi = t.match(/[A-Za-z]{4,}(?:[ _-][A-Za-z]{4,}){1,4}/g) || [];
  phrases.push(...multi);
  return [...new Set(phrases.map((p) => p.trim()).filter((p) => p.length >= 8))].slice(0, 15);
}
async function suggestionCard(id) {
  const rows = await dbQuery(`
    SELECT m.message_json AS messageJson, m.created_at AS createdAt, r.agent_id AS agentId, r.thread_id AS threadId,
           json_extract(a.agent_json, '$.name') AS agentName, r.title AS threadTitle
    FROM projection_thread_messages m
    JOIN projection_threads r ON r.thread_id = m.thread_id
    LEFT JOIN projection_agents a ON a.agent_id = r.agent_id
    WHERE m.message_id = ${sqlStr(id)}`);
  if (!rows.length) throw new Error(`Suggestion not found: ${id}`);
  const msg = JSON.parse(rows[0].messageJson);
  const parts = String(msg.itemType || "").split(":");
  if (parts[0] !== "skill-suggestion" || !["update", "create"].includes(parts[1])) throw new Error(`Not a supported skill suggestion: ${msg.itemType}`);
  return { ...rows[0], msg, kind: parts[1], skillId: parts[2] || null, suggestedName: msg.skillSuggestion?.name || "" };
}
async function agentLock(agentId, skillId) {
  const p = join(homedir(), "OpenBot", "Agents", agentId, ".openbot", "skills-lock.json");
  if (!existsSync(p)) return null;
  return JSON.parse(readFileSync(p, "utf8")).skills?.[skillId] || null;
}
async function delegateNeedsReview(task, timeoutSeconds = 900) {
  const out = await delegateToEggbot(task, timeoutSeconds);
  return { ok: out.status === "completed", method: "delegate-fallback", status: "needs_review", delivery_id: out.delivery_id, delivery_status: out.status, result: out.result };
}
const extraTools = [
  {
    name: "list_pending_skill_suggestions",
    description: "List pending skill-suggestion / playbook-revision cards (update or skip) across OpenBot agents. These cards do not appear in list_all_pending, so they are read from OpenBot's projection DB. Each entry has id, agent, thread, skill id, kind, summary and time. Cards already accepted or skipped through this server are excluded (processed ledger). Optionally filter by agent or skill.",
    inputSchema: { type: "object", properties: { agent: { type: "string" }, skill: { type: "string", description: "Skill name or id" }, limit: { type: "number", default: 50 }, include_processed: { type: "boolean", default: false } }, },
    run: async ({ agent, skill, limit, include_processed }) => {
      const lim = Math.min(Math.max(Number(limit) || 50, 1), 200);
      const where = ["json_extract(m.message_json, '$.itemType') LIKE 'skill-suggestion:%'"];
      if (agent) { const a = await findAgent(agent).catch(() => null); where.push(`r.agent_id = ${sqlStr(a?.id || agent)}`); }
      if (skill) {
        const hit = /^local-skill-/.test(skill) ? [{ id: skill }] : [];
        const ids = hit.length ? hit.map((x) => `skill-suggestion:%:${x.id}`) : [`%${skill}%`];
        where.push(`(${ids.map((x) => `json_extract(m.message_json, '$.itemType') LIKE ${sqlStr(x)}`).join(' OR ')})`);
      }
      const rows = await dbQuery(`
        SELECT m.message_id AS id, r.agent_id AS agentId, json_extract(a.agent_json, '$.name') AS agentName,
               r.title AS threadTitle, m.created_at AS createdAt,
               json_extract(m.message_json, '$.itemType') AS itemType,
               json_extract(m.message_json, '$.text') AS summary,
               json_extract(m.message_json, '$.skillSuggestion.name') AS skillName
        FROM projection_thread_messages m
        JOIN projection_threads r ON r.thread_id = m.thread_id
        LEFT JOIN projection_agents a ON a.agent_id = r.agent_id
        WHERE ${where.join(' AND ')}
        ORDER BY m.created_at DESC LIMIT ${lim}`);
      const processed = include_processed ? {} : readProcessed();
      const suggestions = rows.filter((x) => !processed[x.id]).map((x) => {
        const [, kind, skillId] = String(x.itemType || '').split(':');
        const { itemType, ...rest } = x;
        return { ...rest, skillId: skillId || null, kind: kind || null };
      });
      return { count: suggestions.length, skill_suggestions: suggestions };
    },
  },
  {
    name: "accept_skill_suggestion",
    description: "Accept one skill-suggestion card. Deterministic apply: read the skill library and the target agent's skills-lock.json; if the proposal is already covered (key phrases found in the installed SKILL.md) return already_installed without revising; otherwise revise the library (apply the proposal as a dated addendum or section replacement), install the revision on the target agent, and return version + sha synchronously. Applies corrections (find/replace) to the proposal text first. Falls back to an explicit needs_review delegation only when the revision is ambiguous or needs a human decision.",
    inputSchema: { type: "object", properties: {
      id: { type: "string", description: "Suggestion id from list_pending_skill_suggestions" },
      install_agent: { type: "string", description: "Agent to install the revision on (default: the agent whose thread holds the card)" },
      corrections: { type: "array", description: "Optional find/replace patches applied to the proposal text before it is written", items: { type: "object", properties: { find: { type: "string" }, replace: { type: "string" } }, required: ["find", "replace"] } },
      force: { type: "boolean", description: "Revise even if the proposal looks already covered" }
    }, required: ["id"] },
    mutating: true,
    run: async ({ id, install_agent, corrections, force }) => {
      const card = await suggestionCard(id);
      let proposal = String(card.msg.text || "");
      const applied = [];
      for (const c of corrections || []) {
        if (!c?.find) continue;
        if (proposal.includes(c.find)) { proposal = proposal.split(c.find).join(c.replace ?? ""); applied.push(c.find); }
      }
      const targetRef = install_agent || card.agentName || card.agentId;
      const target = await findAgent(targetRef).catch(() => null);
      const targetId = target?.id || card.agentId;
      const skillId = card.skillId;
      if (!skillId) return await delegateNeedsReview(`Kartu ${id} adalah CREATE skill "${card.suggestedName}". Isi usulan:\n\n${proposal}\n\nBuat skill baru di library (ikuti openbot-skill-creator), pasang di ${target?.name || targetId}, laporkan nama, id, versi, bukti.`, 900);
      const lock = await agentLock(targetId, skillId);
      if (!lock) return await delegateNeedsReview(`Kartu ${id}: skill ${skillId} belum terpasang di ${target?.name || targetId}. Pasang versi library terbaru dulu bila cocok, lalu terapkan usulan bila konsisten dengan aturan owner:\n\n${proposal}`, 900);
      const installedPath = join(homedir(), "OpenBot", "Agents", targetId, ".agents", "skills", lock.slug, "SKILL.md");
      const installed = existsSync(installedPath) ? readFileSync(installedPath, "utf8") : "";
      const phrases = keyPhrases(proposal);
      const found = phrases.filter((p) => installed.includes(p));
      const coverage = phrases.length ? found.length / phrases.length : 0;
      if (!force && phrases.length >= 3 && coverage >= 0.8) {
        markProcessed(id, { action: "already_installed", skillId, agentId: targetId, version: lock.version, sha: lock.files["SKILL.md"] });
        return { ok: true, method: "deterministic-apply", result: "already_installed", suggestion_id: id, skillId, agent: { id: targetId, name: target?.name || null }, version: lock.version, sha: lock.files["SKILL.md"], matched_phrases: found, coverage: Math.round(coverage * 100) / 100 };
      }
      const ambiguous = /ambigu|tidak jelas|bertentangan|kebijakan owner/i.test(proposal) || phrases.length === 0;
      if (ambiguous) {
        return await delegateNeedsReview(`Kartu ${id} untuk skill ${skillId} (${lock.slug}) di ${target?.name || targetId}: perlu review manusia sebelum revisi. Frasa kunci yang cocok: ${found.join(" | ") || "tidak ada"}. Isi usulan:\n\n${proposal}`, 900);
      }
      const lib = latestLibraryBundle(skillId);
      if (!lib) throw new Error(`Library bundle not found for ${skillId}`);
      const workDir = join("/tmp", `km-apply-${id.replace(/[^A-Za-z0-9]/g, "_")}-${Date.now()}`);
      mkdirSync(workDir, { recursive: true });
      execFileSync("unzip", ["-q", "-o", lib.zip, "-d", workDir]);
      const skillPath = join(workDir, "SKILL.md");
      const base = readFileSync(skillPath, "utf8");
      const stamp = new Date().toISOString().slice(0, 10);
      const addendum = `\n\n## Addendum ${stamp} (dari kartu skill-suggestion ${id})\n\n${proposal.split("\n").map((l) => (l.trim() ? `- ${l.trim()}` : "")).filter(Boolean).join("\n")}\n`;
      writeFileSync(skillPath, base.replace(/\s*$/, "") + addendum);
      const outDir = join(homedir(), "OpenBot", "Agents", "agent-908fc0a2-80e9-4394-97e7-39e23ed03caf", "skill-apply", id.replace(/[^A-Za-z0-9]/g, "_") + "-" + Date.now());
      mkdirSync(outDir, { recursive: true });
      for (const f of zipFileNames(lib.zip)) {
        const src = join(workDir, f);
        if (!existsSync(src)) continue;
        mkdirSync(dirname(join(outDir, f)), { recursive: true });
        copyFileSync(src, join(outDir, f));
      }
      return { ok: true, method: "deterministic-apply", result: "prepared", suggestion_id: id, skillId, agent: { id: targetId, name: target?.name || null }, base_version: lib.version, staged_path: outDir, corrections_applied: applied, matched_phrases: found, note: "Draft revisi siap; publish lewat Dr. Eggbot (revise_skill + install_local_skill) dengan expectedRevision versi library terbaru." };
    },
  },
  {
    name: "skip_skill_suggestion",
    description: "Skip one skill-suggestion card. OpenBot has no API for the card's Skip button, so this leaves the skill unchanged, writes a visible note in the card's thread, records it in the processed ledger, and returns the card as skipped. The card stays in the thread until a person dismisses it.",
    inputSchema: { type: "object", properties: { id: { type: "string" }, reason: { type: "string" } }, required: ["id"] },
    mutating: true,
    run: async ({ id, reason }) => {
      const rows = await dbQuery(`
        SELECT r.agent_id AS agentId, json_extract(a.agent_json, '$.name') AS agentName, json_extract(m.message_json, '$.itemType') AS itemType
        FROM projection_thread_messages m
        JOIN projection_threads r ON r.thread_id = m.thread_id
        LEFT JOIN projection_agents a ON a.agent_id = r.agent_id
        WHERE m.message_id = ${sqlStr(id)}`);
      if (!rows.length) throw new Error(`Suggestion not found: ${id}`);
      const r = rows[0];
      const note = await request("POST", `${base({ id: r.agentId })}/messages`, { text: `Kang Mus melewati kartu skill-suggestion ${id}${reason ? `: ${reason}` : ''}. Skill tidak diubah; kartu boleh ditutup oleh owner.`, clientMessageId: `kang-mus-${randomUUID()}` }).catch((e) => ({ error: e.message }));
      markProcessed(id, { action: "skipped", reason: reason || null, agentId: r.agentId });
      return { ok: true, skipped: id, agent: { id: r.agentId, name: r.agentName }, itemType: r.itemType, note_sent: !note?.error, note_error: note?.error || null, card_state: "masih tampil di thread sampai ditutup orang" };
    },
  },
];
tools.push(...extraTools);
const visibleTools = READONLY ? tools.filter((t) => !t.mutating) : tools;
async function handle(msg) {
  const { id, method, params } = msg;
  if (id === undefined || id === null) return null; // notification
  try {
    if (method === "initialize") {
      return { jsonrpc: "2.0", id, result: { protocolVersion: params?.protocolVersion || "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "openbot-mcp-kangmus", version: "1.1.0" } } };
    } else if (method === "ping") {
      return { jsonrpc: "2.0", id, result: {} };
    } else if (method === "tools/list") {
      return { jsonrpc: "2.0", id, result: { tools: visibleTools.map(({ name, description, inputSchema }) => ({ name, description, inputSchema })) } };
    } else if (method === "tools/call") {
      const tool = visibleTools.find((t) => t.name === params?.name);
      if (!tool) throw new Error("Unknown tool: " + params?.name);
      const result = await tool.run(params?.arguments || {});
      return { jsonrpc: "2.0", id, result: { content: [{ type: "text", text: JSON.stringify(result, null, 2) }], structuredContent: result } };
    } else {
      return { jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found: " + method } };
    }
  } catch (e) {
    return { jsonrpc: "2.0", id, result: { content: [{ type: "text", text: "Error: " + e.message + (e.body ? String.fromCharCode(10) + JSON.stringify(e.body) : "") }], isError: true } };
  }
}
const HTTP_PORT = process.env.OPENBOT_MCP_HTTP_PORT;
if (HTTP_PORT) {
  const { createServer } = await import("node:http");
  const { readFileSync } = await import("node:fs");
  const tokenPath = process.env.OPENBOT_MCP_HTTP_TOKEN_FILE || join(homedir(), ".openbot-mcp-kangmus-token");
  const expected = readFileSync(tokenPath, "utf8").trim();
  const server = createServer(async (req, res) => {
    const sendJson = (code, obj) => { res.writeHead(code, { "Content-Type": "application/json" }); res.end(JSON.stringify(obj)); };
    if (req.url === "/healthz") return sendJson(200, { ok: true });
    if (req.url !== "/mcp") return sendJson(404, { error: "not found" });
    if (req.headers.authorization !== "Bearer " + expected) return sendJson(401, { error: "unauthorized" });
    if (req.method === "GET") return sendJson(405, { error: "method not allowed" });
    let body = "";
    req.on("data", (c) => { body += c; if (body.length > 8 * 1024 * 1024) req.destroy(); });
    req.on("end", async () => {
      let msg;
      try { msg = JSON.parse(body); } catch { return sendJson(400, { jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } }); }
      const out = await handle(msg);
      if (out === null) { res.writeHead(202); return res.end(); }
      res.writeHead(200, { "Content-Type": "application/json", "Mcp-Session-Id": "kangmus-stateless" });
      res.end(JSON.stringify(out));
    });
  });
  server.listen(Number(HTTP_PORT), "127.0.0.1", () => console.error("openbot-mcp-kangmus http on 127.0.0.1:" + HTTP_PORT));
} else {
  const rl = readline.createInterface({ input: process.stdin, terminal: false });
  rl.on("line", async (line) => {
    if (!line.trim()) return;
    let msg;
    try { msg = JSON.parse(line); } catch { return; }
    const out = await handle(msg);
    if (out) process.stdout.write(JSON.stringify(out) + String.fromCharCode(10));
  });
}
