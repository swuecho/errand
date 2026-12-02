// The jobs page: Preact components written with htm, no build step.
// The server (errand_admin.ml) serves this file, the vendored modules, and
// a JSON API under `${BASE}/api`. Text in templates is escaped by Preact.

import { h, render } from "preact";
import { useState, useEffect, useCallback } from "preact/hooks";
import htm from "htm";

const html = htm.bind(h);

const root = document.getElementById("app");
const BASE = root.dataset.base; // "" or "/admin/jobs", never a trailing "/"
const CSRF = root.dataset.csrf;
const STATES = ["pending", "available", "running", "completed", "discarded", "cancelled"];
const REFRESH_MS = 3000;

// ---------- talking to the server ----------

async function api(path, options = {}) {
  const res = await fetch(`${BASE}/api${path}`, {
    ...options,
    headers: { "X-CSRF-Token": CSRF, ...options.headers },
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error || `${res.status} ${res.statusText}`);
  return body;
}

// Fetches `path` now and every few seconds while the tab is visible.
function useLive(path) {
  const [state, setState] = useState({ data: null, error: null });
  const load = useCallback(
    () =>
      api(path).then(
        (data) => setState({ data, error: null }),
        (error) => setState((s) => ({ ...s, error })),
      ),
    [path],
  );
  useEffect(() => {
    setState({ data: null, error: null });
    load();
    const timer = setInterval(() => !document.hidden && load(), REFRESH_MS);
    return () => clearInterval(timer);
  }, [load]);
  return { ...state, reload: load };
}

// ---------- routing: "/" the jobs, "/123" a job, "/workflows" and
// "/workflows/<id>" the workflows ----------

function currentRoute() {
  const path = location.pathname.slice(BASE.length).replace(/^\/+|\/+$/g, "");
  const state = new URLSearchParams(location.search).get("state");
  if (path === "") return { page: "list", state: STATES.includes(state) ? state : null };
  if (/^\d+$/.test(path)) return { page: "job", id: Number(path) };
  if (path === "workflows") return { page: "workflows" };
  const wf = path.match(/^workflows\/(.+)$/);
  if (wf) return { page: "workflow", id: decodeURIComponent(wf[1]) };
  return { page: "missing" };
}

function navigate(href) {
  history.pushState(null, "", href);
  dispatchEvent(new PopStateEvent("popstate"));
  scrollTo(0, 0);
}

function useRoute() {
  const [route, setRoute] = useState(currentRoute);
  useEffect(() => {
    const onPop = () => setRoute(currentRoute());
    addEventListener("popstate", onPop);
    return () => removeEventListener("popstate", onPop);
  }, []);
  return route;
}

// An <a> that changes the page without reloading it (a plain link otherwise).
function Link({ href, children, ...props }) {
  const onClick = (e) => {
    if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
    e.preventDefault();
    navigate(href);
  };
  return html`<a href=${href} onClick=${onClick} ...${props}>${children}</a>`;
}

const listHref = (state) => (state ? `${BASE}/?state=${state}` : `${BASE}/`);
const jobHref = (id) => `${BASE}/${id}`;
const workflowsHref = () => `${BASE}/workflows`;
const workflowHref = (id) => `${BASE}/workflows/${encodeURIComponent(id)}`;

// Jobs | Workflows, above every page.
function Nav({ current }) {
  return html`
    <nav class="top">
      <${Link} href=${listHref(null)} class=${current === "jobs" ? "on" : ""}>Jobs<//>
      <${Link} href=${workflowsHref()} class=${current === "workflows" ? "on" : ""}>Workflows<//>
    </nav>`;
}

// ---------- small pieces ----------

function Badge({ state }) {
  return html`<span class="badge ${state}"><span class="dot"></span>${state}</span>`;
}

function Empty({ children }) {
  return html`<div class="card"><p class="empty">${children}</p></div>`;
}

function Flash({ message }) {
  return message ? html`<div class="flash">${message}</div>` : null;
}

function Problem({ error }) {
  return error ? html`<div class="flash problem">${error.message}</div>` : null;
}

// "2026-11-19 14:30:05 UTC" and "3 min ago" / "in 40s".
function Time({ at }) {
  if (at == null) return html`<span class="none">—</span>`;
  const date = new Date(at * 1000);
  const stamp = date.toISOString().replace("T", " ").slice(0, 19) + " UTC";
  const d = Math.abs(Date.now() / 1000 - at);
  const span =
    d < 60 ? `${Math.round(d)}s`
    : d < 3600 ? `${Math.round(d / 60)} min`
    : d < 86400 ? `${(d / 3600).toFixed(1)} h`
    : `${(d / 86400).toFixed(1)} days`;
  const rel = at > Date.now() / 1000 ? `in ${span}` : `${span} ago`;
  return html`${stamp}<span class="rel">${rel}</span>`;
}

// Cancel a waiting or running job, or retry a discarded or cancelled one.
// A running job is asked to stop: its worker cancels it.
function ActionButton({ job, onDone }) {
  const [busy, setBusy] = useState(false);
  const action =
    job.state === "available" || job.state === "pending" || job.state === "running" ? "cancel"
    : job.state === "discarded" || job.state === "cancelled" ? "retry"
    : null;
  if (!action) return null;
  const run = async () => {
    setBusy(true);
    try {
      const { changed } = await api(`/jobs/${job.id}/${action}`, { method: "POST" });
      const past =
        action === "retry" ? "retried"
        : job.state === "running" ? "asked to stop"
        : "cancelled";
      onDone(changed ? `Job ${job.id} ${past}.` : `Job ${job.id} can't be ${past} now.`);
    } catch (error) {
      onDone(error.message);
    } finally {
      setBusy(false);
    }
  };
  return html`
    <button class=${action} disabled=${busy} onClick=${run}>
      ${action === "cancel" ? "Cancel" : "Retry"}
    </button>`;
}

// ---------- the list ----------

function countOf(counts, state, queue) {
  return counts
    .filter((c) => c.state === state && (queue === undefined || c.queue === queue))
    .reduce((sum, c) => sum + c.count, 0);
}

function Stats({ counts }) {
  return html`
    <div class="stats">
      ${STATES.map((state) => html`
        <${Link} class="stat" href=${listHref(state)}>
          <div class="label"><span class="dot ${state}"></span>${state}</div>
          <div class="value">${countOf(counts, state)}</div>
        <//>`)}
    </div>`;
}

// Pause a queue, or resume one that is paused.
function PauseButton({ queue, onDone }) {
  const [busy, setBusy] = useState(false);
  const action = queue.paused_at == null ? "pause" : "resume";
  const run = async () => {
    setBusy(true);
    try {
      await api(`/queues/${encodeURIComponent(queue.name)}/${action}`, { method: "POST" });
      onDone(`Queue ${queue.name} ${action === "pause" ? "paused" : "resumed"}.`);
    } catch (error) {
      onDone(error.message);
    } finally {
      setBusy(false);
    }
  };
  return html`
    <button class=${action === "pause" ? "cancel" : "retry"} disabled=${busy} onClick=${run}>
      ${action === "pause" ? "Pause" : "Resume"}
    </button>`;
}

function ByQueue({ counts, queueList, onDone }) {
  const queues = [...new Set([...counts.map((c) => c.queue), ...queueList.map((q) => q.name)])].sort();
  const info = (name) => queueList.find((q) => q.name === name) ?? { name, paused_at: null };
  if (queues.length === 0) return html`<${Empty}>The table is empty.<//>`;
  return html`
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Queue</th>
            ${STATES.map((state) => html`<th class="n">${state}</th>`)}
            <th></th>
          </tr>
        </thead>
        <tbody>
          ${queues.map((queue) => html`
            <tr>
              <td class="mono">
                ${queue}
                ${info(queue).paused_at != null && html` <span class="chip">paused</span>`}
              </td>
              ${STATES.map((state) => {
                const n = countOf(counts, state, queue);
                return n === 0
                  ? html`<td class="n zero">0</td>`
                  : html`<td class="n"><${Link} href=${listHref(state)}>${n}<//></td>`;
              })}
              <td class="n"><${PauseButton} queue=${info(queue)} onDone=${onDone} /></td>
            </tr>`)}
        </tbody>
      </table>
    </div>`;
}

function Tabs({ current }) {
  const tab = (label, state) => html`
    <${Link} href=${listHref(state)} class=${state === current ? "on" : ""}>${label}<//>`;
  return html`
    <nav class="tabs">
      ${tab("All", null)}
      ${STATES.map((state) => tab(state[0].toUpperCase() + state.slice(1), state))}
    </nav>`;
}

function JobRow({ job, onDone }) {
  return html`
    <tr>
      <td class="mono id"><${Link} href=${jobHref(job.id)}>#${job.id}<//></td>
      <td class="mono"><${Link} class="kind" href=${jobHref(job.id)}>${job.kind}<//></td>
      <td>
        <span class="chip">${job.queue}</span>
        ${(job.tags ?? []).map((t) => html` <span class="chip tag">${t}</span>`)}
      </td>
      <td><${Badge} state=${job.state} /></td>
      <td class="n attempts"><b>${job.attempt}</b> / ${job.max_attempts}</td>
      <td class="error" title=${job.last_error ?? ""}>${job.last_error}</td>
      <td class="n"><${ActionButton} job=${job} onDone=${onDone} /></td>
    </tr>`;
}

function JobsTable({ jobs, onDone }) {
  if (jobs.length === 0) return html`<${Empty}>No jobs here.<//>`;
  return html`
    <div class="card">
      <table>
        <thead>
          <tr>
            <th>Job</th><th>Kind</th><th>Queue</th><th>State</th>
            <th class="n">Attempts</th><th>Last error</th><th></th>
          </tr>
        </thead>
        <tbody>
          ${jobs.map((job) => html`<${JobRow} key=${job.id} job=${job} onDone=${onDone} />`)}
        </tbody>
      </table>
    </div>`;
}

function ListPage({ state }) {
  const { data, error, reload } = useLive(state ? `/jobs?state=${state}` : "/jobs");
  const [flash, setFlash] = useState(null);
  const onDone = (message) => {
    setFlash(message);
    reload();
  };
  if (!data) return html`<${Problem} error=${error} />`;
  const total = data.counts.reduce((sum, c) => sum + c.count, 0);
  return html`
    <${Nav} current="jobs" />
    <header>
      <h1>Jobs</h1>
      <span>${total} in the table</span>
      <span class="live">Live</span>
    </header>
    <${Problem} error=${error} />
    <${Flash} message=${flash} />
    <${Stats} counts=${data.counts} />
    <h2>By queue</h2>
    <${ByQueue} counts=${data.counts} queueList=${data.queues ?? []} onDone=${onDone} />
    <h2>Newest jobs</h2>
    <${Tabs} current=${state} />
    <${JobsTable} jobs=${data.jobs} onDone=${onDone} />`;
}

// ---------- one job ----------

function Field({ label, children }) {
  return html`<dt>${label}</dt><dd>${children}</dd>`;
}

const orNone = (value, show = (v) => v) =>
  value == null ? html`<span class="none">—</span>` : show(value);

function JobPage({ id }) {
  const { data: job, error, reload } = useLive(`/jobs/${id}`);
  const [flash, setFlash] = useState(null);
  const back = html`<${Link} class="back" href=${listHref(null)}>← All jobs<//>`;
  if (!job) return html`${back}<${Problem} error=${error} />`;
  const onDone = (message) => {
    setFlash(message);
    reload();
  };
  return html`
    ${back}
    <header>
      <h1><span class="id">#${job.id} </span>${job.kind}</h1>
      <${Badge} state=${job.state} />
      ${job.cancel_requested_at != null && job.state === "running" && html`<span class="chip">stopping</span>`}
      <div class="actions"><${ActionButton} job=${job} onDone=${onDone} /></div>
    </header>
    <${Problem} error=${error} />
    <${Flash} message=${flash} />
    <div class="card">
      <dl class="details">
        <${Field} label="Queue"><span class="chip">${job.queue}</span><//>
        <${Field} label="Attempts">${job.attempt} of ${job.max_attempts}<//>
        <${Field} label="Priority">${job.priority}<//>
        <${Field} label="Created"><${Time} at=${job.created_at} /><//>
        <${Field} label=${job.state === "available" ? "Due" : "Last taken"}>
          <${Time} at=${job.run_at} />
        <//>
        <${Field} label="Finished"><${Time} at=${job.finished_at} /><//>
        <${Field} label="Worker">${orNone(job.locked_by, (w) => html`<code>${w}</code>`)}<//>
        <${Field} label="Lease until"><${Time} at=${job.locked_until} /><//>
        <${Field} label="Unique key">${orNone(job.unique_key, (k) => html`<code>${k}</code>`)}<//>
        <${Field} label="Tags">
          ${job.tags.length === 0
            ? html`<span class="none">—</span>`
            : job.tags.map((t) => html`<span class="chip tag">${t}</span> `)}
        <//>
        ${job.cancel_requested_at != null && html`
          <${Field} label="Cancel asked"><${Time} at=${job.cancel_requested_at} /><//>`}
        ${job.workflow && html`
          <${Field} label="Workflow">
            <${Link} class="mono" href=${workflowHref(job.workflow.id)}>${job.workflow.id}<//>
            <span class="rel">task ${job.workflow.task}</span>
          <//>
          <${Field} label="Waits for">
            ${job.deps.length === 0
              ? html`<span class="none">nothing</span>`
              : job.deps.map((d) => html`<span class="chip">${d}</span> `)}
          <//>
          ${job.blocked_by && html`
            <${Field} label="Cancelled because">
              <span class="chip">${job.blocked_by}</span><span class="rel">failed</span>
            <//>`}`}
      </dl>
    </div>
    <h2>Argument</h2>
    <div class="card"><pre class="args">${job.args}</pre></div>
    ${Object.keys(job.metadata).length > 0 && html`
      <h2>Metadata</h2>
      <div class="card"><pre class="args">${JSON.stringify(job.metadata, null, 2)}</pre></div>`}
    <h2>Errors (${job.errors.length})</h2>
    ${job.errors.length === 0
      ? html`<${Empty}>No errors.<//>`
      : html`
        <div class="card">
          <ol class="errors">
            ${job.errors.map((e) => html`
              <li>
                <span class="attempt">${e.attempt}</span>
                <div>
                  ${e.at != null && html`<div class="when"><${Time} at=${e.at} /></div>`}
                  <pre>${e.error}</pre>
                </div>
              </li>`)}
          </ol>
        </div>`}`;
}

// ---------- workflows ----------

const tasks = (n) => (n === 1 ? "1 task" : `${n} tasks`);

// How many of a workflow's tasks are in each state, as one bar.
function Progress({ counts }) {
  const total = STATES.reduce((sum, s) => sum + (counts[s] || 0), 0);
  if (total === 0) return null;
  return html`
    <div class="progress" title=${STATES.filter((s) => counts[s]).map((s) => `${counts[s]} ${s}`).join(", ")}>
      ${STATES.filter((s) => counts[s]).map(
        (s) => html`<span class=${`seg ${s}`} style=${`flex: ${counts[s]}`}></span>`,
      )}
    </div>`;
}

function WorkflowsPage() {
  const { data, error } = useLive("/workflows");
  if (!data) return html`<${Nav} current="workflows" /><${Problem} error=${error} />`;
  return html`
    <${Nav} current="workflows" />
    <header>
      <h1>Workflows</h1>
      <span>the newest ${data.workflows.length}</span>
      <span class="live">Live</span>
    </header>
    <${Problem} error=${error} />
    ${data.workflows.length === 0
      ? html`<${Empty}>No workflows.<//>`
      : html`
        <div class="card">
          <table>
            <thead><tr><th>Workflow</th><th>Created</th><th class="n">Run</th><th class="n">Tasks</th><th class="bar">Progress</th></tr></thead>
            <tbody>
              ${data.workflows.map((w) => {
                const total = Object.values(w.counts).reduce((a, b) => a + b, 0);
                return html`
                  <tr>
                    <td>
                      <${Link} class="kind" href=${workflowHref(w.id)}>${w.name || html`<span class="mono">${w.id}</span>`}<//>
                      ${w.name && html`<div class="sub mono">${w.id}</div>`}
                    </td>
                    <td><${Time} at=${w.created_at} /></td>
                    <td class="n">${w.attempt}</td>
                    <td class="n">${total}</td>
                    <td class="bar"><${Progress} counts=${w.counts} /></td>
                  </tr>`;
              })}
            </tbody>
          </table>
        </div>`}`;
}

// Each task's column: 0 for a task that waits for nothing, else one more
// than the furthest of what it waits for.
function columns(tasks) {
  const byName = new Map(tasks.map((t) => [t.task, t]));
  const depth = new Map();
  const of = (t, seen = new Set()) => {
    if (depth.has(t.task)) return depth.get(t.task);
    if (seen.has(t.task)) return 0;
    seen.add(t.task);
    const d = t.deps.reduce((m, n) => (byName.has(n) ? Math.max(m, of(byName.get(n), seen) + 1) : m), 0);
    depth.set(t.task, d);
    return d;
  };
  const cols = [];
  for (const t of tasks) (cols[of(t)] ||= []).push(t);
  return cols;
}

function TaskCard({ t }) {
  return html`
    <${Link} class=${`task ${t.state}`} href=${jobHref(t.job)}>
      <div class="task-head"><span class="task-name">${t.task}</span><${Badge} state=${t.state} /></div>
      <div class="task-kind mono">${t.kind}</div>
      ${t.deps.length > 0 && html`<div class="task-line">after ${t.deps.join(", ")}</div>`}
      ${t.ignore.length > 0 && html`<div class="task-line">goes ahead if they're ${t.ignore.join(" or ")}</div>`}
      ${t.condition && html`<div class="task-line mono" title=${t.condition}>if ${t.condition}</div>`}
      ${t.blocked_by && html`<div class="task-line error">${t.blocked_by} failed</div>`}
      ${t.state === "cancelled" && !t.blocked_by && t.last_error?.startsWith("skipped:") && html`<div class="task-line">skipped: the condition was false</div>`}
      ${t.output != null && html`<div class="task-line mono" title=${t.output}>→ ${t.output}</div>`}
      <div class="task-line attempts">${t.attempt} / ${t.max_attempts} attempts</div>
    <//>`;
}

function WorkflowActions({ wf, onDone }) {
  const [busy, setBusy] = useState(false);
  const [mode, setMode] = useState("failed");
  const [reset, setReset] = useState(false);
  const active = wf.tasks.some((t) => ["pending", "available", "running"].includes(t.state));
  const waiting = wf.tasks.some((t) => ["pending", "available"].includes(t.state));
  const id = encodeURIComponent(wf.id);
  const post = async (path, message) => {
    setBusy(true);
    try {
      onDone(message(await api(path, { method: "POST" })));
    } catch (error) {
      onDone(error.message);
    } finally {
      setBusy(false);
    }
  };
  return html`
    <div class="actions wf-actions">
      ${waiting && html`
        <button class="cancel" disabled=${busy}
          onClick=${() => post(`/workflows/${id}/cancel`, (r) => `${tasks(r.cancelled)} cancelled.`)}>
          Cancel workflow
        </button>`}
      ${!active && html`
        <select value=${mode} onChange=${(e) => setMode(e.target.value)} disabled=${busy}>
          <option value="failed">Failed tasks</option>
          <option value="failed_and_downstream">Failed and after</option>
          <option value="all">All tasks</option>
        </select>
        <label class="check"><input type="checkbox" checked=${reset} onChange=${(e) => setReset(e.target.checked)} /> reset history</label>
        <button class="retry" disabled=${busy}
          onClick=${() => post(`/workflows/${id}/retry?mode=${mode}${reset ? "&reset=1" : ""}`, (r) => `${tasks(r.retried)} retried.`)}>
          Retry
        </button>`}
    </div>`;
}

function WorkflowPage({ id }) {
  const { data: wf, error, reload } = useLive(`/workflows/${encodeURIComponent(id)}`);
  const [flash, setFlash] = useState(null);
  const back = html`<${Link} class="back" href=${workflowsHref()}>← All workflows<//>`;
  if (!wf) return html`${back}<${Problem} error=${error} />`;
  const onDone = (message) => {
    setFlash(message);
    reload();
  };
  const counts = {};
  for (const t of wf.tasks) counts[t.state] = (counts[t.state] || 0) + 1;
  return html`
    ${back}
    <header>
      <h1>${wf.name || html`<span class="mono">${wf.id}</span>`}</h1>
      ${wf.name && html`<span class="mono">${wf.id}</span>`}
      <span>run ${wf.attempt}</span>
      <${WorkflowActions} wf=${wf} onDone=${onDone} />
    </header>
    <${Problem} error=${error} />
    <${Flash} message=${flash} />
    <div class="wf-summary">
      <${Progress} counts=${counts} />
      <span>${STATES.filter((s) => counts[s]).map((s) => `${counts[s]} ${s}`).join(" · ")}</span>
    </div>
    <h2>Tasks, in the order they can run</h2>
    <div class="graph">
      ${columns(wf.tasks).map(
        (col, i) => html`
          <div class="col">
            <div class="col-head">${i === 0 ? "First" : `Step ${i + 1}`}</div>
            ${col.map((t) => html`<${TaskCard} t=${t} />`)}
          </div>`,
      )}
    </div>`;
}

// ---------- the app ----------

function App() {
  const route = useRoute();
  useEffect(() => {
    document.title =
      route.page === "job" ? `Job #${route.id} · errand`
      : route.page === "workflows" ? "Workflows · errand"
      : route.page === "workflow" ? `Workflow ${route.id} · errand`
      : "Jobs · errand";
  }, [route]);
  if (route.page === "list") return html`<${ListPage} state=${route.state} />`;
  if (route.page === "job") return html`<${JobPage} key=${route.id} id=${route.id} />`;
  if (route.page === "workflows") return html`<${WorkflowsPage} />`;
  if (route.page === "workflow") return html`<${WorkflowPage} key=${route.id} id=${route.id} />`;
  return html`
    <${Link} class="back" href=${listHref(null)}>← All jobs<//>
    <${Empty}>There is no such page.<//>`;
}

render(html`<${App} />`, root);
