"use strict";

/**
 * pipeline.js
 * ───────────
 * Pipeline Visualizer for the Data Pipeline section (#pipeline).
 *
 * Responsibilities:
 *   1. Load scenario list from GET /api/demo/scenarios and populate the picker.
 *   2. When "Run scenario" is clicked: POST /api/demo/run, then poll GET /api/demo/log.
 *   3. Animate pipeline nodes (source → debezium → kafka → target) as each step
 *      transitions through the stages signalled by the SSE event stream.
 *   4. Render a step-by-step log card beneath the diagram.
 *
 * The module hooks into the shared SSE event source created by app.js via the
 * global `window.pipelineOnInventoryEvent` callback — app.js calls this whenever
 * an SSE "inventory" event arrives so pipeline.js can drive the arrow animations.
 */

// ── DOM shortcuts ──────────────────────────────────────────────────────────────
const $p = (id) => document.getElementById(id);

// ── State ──────────────────────────────────────────────────────────────────────
let _pipelineRunning = false;
let _pipelineTimer   = null;
let _currentStepCount = 0;
let _totalStepCount   = 0;

// Node state: "idle" | "active" | "done" | "error"
const NODES   = ["producer", "kafka", "source", "debezium", "target"];
const ARROWS  = ["command", "apply", "cdc", "sink"];
const LABELS  = {
  producer: { idle: "Idle", active: "Producing...", done: "Command sent", error: "Error" },
  source:   { idle: "Idle",        active: "Writing…",    done: "Committed",    error: "Error" },
  debezium: { idle: "Idle",        active: "Reading WAL…", done: "Event emitted", error: "Error" },
  kafka:    { idle: "Idle",        active: "Publishing…", done: "In topic",     error: "Error" },
  target:   { idle: "Idle",        active: "Applying…",   done: "Synced ✓",     error: "Error" },
};

// ── Helpers ───────────────────────────────────────────────────────────────────

function setNodeState(nodeId, state) {
  const el = $p(`pnode-${nodeId}`);
  if (!el) return;
  el.classList.remove("active", "done", "error");
  if (state !== "idle") el.classList.add(state);
  const statusEl = $p(`pstatus-${nodeId}`);
  if (statusEl) statusEl.textContent = LABELS[nodeId]?.[state] ?? state;
}

function setArrowFlowing(arrowSuffix, flowing) {
  const el = $p(`parrow-${arrowSuffix}`);
  if (!el) return;
  if (flowing) {
    // Remove and re-add to restart CSS animation
    el.classList.remove("flowing");
    void el.offsetWidth; // force reflow
    el.classList.add("flowing");
  } else {
    el.classList.remove("flowing");
  }
}

function resetDiagram() {
  NODES.forEach((n) => setNodeState(n, "idle"));
  ARROWS.forEach((a) => setArrowFlowing(a, false));
}

function fmtLag(ms) {
  if (ms === null || ms === undefined) return "—";
  return `${ms} ms`;
}

function describeStep(step) {
  // step comes from the demo log API: {op, description, store?, from?, to?, qty?}
  return step.description || `${step.operation}`;
}

// ── Scenario picker ────────────────────────────────────────────────────────────

async function loadScenarios() {
  const select = $p("pipeline-scenario-select");
  if (!select) return;
  try {
    const scenarios = await fetch("/api/demo/scenarios").then((r) => r.json());
    select.replaceChildren(
      ...scenarios.map((s) => {
        const opt = document.createElement("option");
        opt.value = s.id;
        opt.textContent = `${s.title} (${s.step_count} steps)`;
        opt.dataset.description = s.description;
        return opt;
      }),
    );
    updateScenarioDesc();
  } catch (_) {
    const opt = document.createElement("option");
    opt.value = "full_cycle";
    opt.textContent = "Full Cycle (5 steps)";
    select.replaceChildren(opt);
  }
}

function updateScenarioDesc() {
  const select = $p("pipeline-scenario-select");
  const desc   = $p("pipeline-scenario-desc");
  if (!select || !desc) return;
  const selected = select.options[select.selectedIndex];
  desc.textContent = selected?.dataset?.description ?? "";
}

// ── Step log rendering ─────────────────────────────────────────────────────────

function renderPipelineStep(step, isRunning) {
  const li = document.createElement("li");
  const state = step.error ? "error" : (isRunning ? "running" : "done");
  li.className = `pipeline-step-item ${state}`;

  // Step number bubble
  const num = document.createElement("span");
  num.className = "step-num";
  num.textContent = step.step;

  // Body
  const body = document.createElement("div");
  body.className = "step-body";
  const strong = document.createElement("strong");
  strong.textContent = describeStep(step);
  const small = document.createElement("small");
  if (step.error) {
    small.textContent = `Error: ${step.error}`;
  } else if (isRunning) {
    small.textContent = "Running…";
  } else {
    const parts = [];
    if (step.confluent_lag_ms !== null && step.confluent_lag_ms !== undefined) {
      parts.push(`Confluent lag: ${fmtLag(step.confluent_lag_ms)}`);
    }
    small.textContent = parts.join(" · ") || (step.in_sync ? "In sync" : "Catching up");
  }
  body.append(strong, small);

  // Lag badge
  const lag = document.createElement("span");
  lag.className = "step-lag";
  if (!step.error && !isRunning) {
    const ms = step.confluent_lag_ms;
    if (ms !== null && ms !== undefined) {
      lag.textContent = fmtLag(ms);
      lag.className   = `step-lag ${ms < 500 ? "ok" : "slow"}`;
    } else {
      lag.textContent = step.in_sync ? "✓" : "—";
      lag.className   = `step-lag ${step.in_sync ? "ok" : ""}`;
    }
  }

  li.append(num, body, lag);
  return li;
}

function renderPipelineLog(log) {
  const stepsSection = $p("pipeline-steps");
  const list         = $p("pipeline-step-list");
  const counter      = $p("pipeline-step-counter");
  if (!stepsSection || !list || !counter) return;

  if (!log.steps || log.steps.length === 0) return;

  stepsSection.hidden = false;
  const steps = log.steps;
  _currentStepCount = steps.length;
  counter.textContent = `${_currentStepCount} / ${_totalStepCount || "?"}`;

  list.replaceChildren(
    ...steps.map((step, i) => {
      const isLast    = i === steps.length - 1;
      const isRunning = log.running && isLast && !step.error;
      return renderPipelineStep(step, isRunning);
    }),
  );

  // Scroll last item into view
  list.lastElementChild?.scrollIntoView({ block: "nearest" });
}

// ── Pipeline node animation driven by SSE events ───────────────────────────────

function onInventoryEvent(message) {
  if (!_pipelineRunning) return;
  const stage = message.stage;
  if (stage === "application_event_received") {
    setNodeState("producer", "done");
    setArrowFlowing("command", true);
    setNodeState("kafka", "done");
    setArrowFlowing("apply", true);
    setNodeState("source", "done");
    setArrowFlowing("cdc", true);
    setNodeState("debezium", "active");
  } else if (stage === "confluent_received") {
    // Data has arrived in Kafka — animate debezium→kafka segment
    setNodeState("debezium", "done");
    setArrowFlowing("sink", true);
    setNodeState("target", "active");
  } else if (stage === "target_applied") {
    // JDBC Sink has committed to Target
    setTimeout(() => setNodeState("target", "done"), 700);
  }
}

// Expose as global so app.js SSE handler can forward events
window.pipelineOnInventoryEvent = onInventoryEvent;

// ── Demo polling ───────────────────────────────────────────────────────────────

async function pollPipelineDemo() {
  try {
    const log = await fetch("/api/demo/log").then((r) => r.json());
    renderPipelineLog(log);

    if (log.running) {
      // Animate the currently-executing step in the diagram
      const last = log.steps[log.steps.length - 1];
      if (last && !last.error) {
        setNodeState("producer", "active");
      }
      _pipelineTimer = setTimeout(pollPipelineDemo, 1000);
      return;
    }

    // Finished
    _pipelineRunning = false;
    $p("btn-pipeline-run").disabled = false;
    $p("btn-pipeline-run").textContent = "▶ Run scenario";

    // Mark all nodes done if no error, reset if error
    const hasError = log.steps.some((s) => s.error);
    if (hasError) {
      NODES.forEach((n) => setNodeState(n, "idle"));
    } else {
      NODES.forEach((n) => setNodeState(n, "done"));
      ARROWS.forEach((a) => setArrowFlowing(a, false));
    }
  } catch (err) {
    $p("pipeline-step-list")?.replaceChildren(
      Object.assign(document.createElement("li"), { textContent: err.message, className: "pipeline-step-item error" }),
    );
    _pipelineRunning = false;
    $p("btn-pipeline-run").disabled = false;
    $p("btn-pipeline-run").textContent = "▶ Run scenario";
  }
}

// ── Run button handler ─────────────────────────────────────────────────────────

async function runPipelineScenario() {
  const select   = $p("pipeline-scenario-select");
  const runBtn   = $p("btn-pipeline-run");
  const scenario = select?.value ?? "full_cycle";

  if (_pipelineRunning) return;

  // Optimistic: look up step count from the option label if available
  const match = (select?.options[select.selectedIndex]?.textContent ?? "").match(/\((\d+) steps\)/);
  _totalStepCount = match ? Number(match[1]) : 0;

  runBtn.disabled = true;
  runBtn.textContent = "Running…";
  resetDiagram();
  $p("pipeline-steps").hidden = true;
  $p("pipeline-step-list")?.replaceChildren();

  try {
    await fetch("/api/demo/run", {
      method:  "POST",
      headers: { "Content-Type": "application/json" },
      body:    JSON.stringify({ scenario }),
    });
  } catch (err) {
    // 409 = already running — still proceed to poll
    if (!err.message?.includes("409")) {
      runBtn.disabled = false;
      runBtn.textContent = "▶ Run scenario";
      return;
    }
  }

  _pipelineRunning = true;
  setNodeState("source", "active");

  clearTimeout(_pipelineTimer);
  pollPipelineDemo();
}

// ── Bootstrap ─────────────────────────────────────────────────────────────────

document.addEventListener("DOMContentLoaded", () => {
  loadScenarios();

  $p("pipeline-scenario-select")?.addEventListener("change", updateScenarioDesc);
  $p("btn-pipeline-run")?.addEventListener("click", runPipelineScenario);
});
