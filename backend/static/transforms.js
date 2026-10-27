"use strict";

const grid = document.getElementById("pipeline-grid");
const template = document.getElementById("pipeline-template");
const runAllButton = document.getElementById("run-all");
const cards = new Map();

function pretty(value) {
  return JSON.stringify(value, null, 2);
}

function setState(card, name, message, detail = "") {
  const state = card.querySelector(".state");
  state.className = `state ${name}`;
  state.querySelector("span").textContent = message;
  state.querySelector("em").textContent = detail;
}

async function pollTarget(pipelineId, eventId, card, startedAt) {
  while (Date.now() - startedAt < 30000) {
    const response = await fetch(`/api/transforms/${pipelineId}/events/${eventId}`);
    const body = await response.json();
    if (!response.ok && response.status !== 202) throw new Error(body.detail || "Target lookup failed");
    if (body.state === "transformed" || body.state === "replicated") {
      card.querySelector(".target-payload").textContent = pretty(body.target);
      const message = body.state === "transformed" ? "Transformation complete" : "Replication complete";
      setState(card, "done", message, `${body.end_to_end_ms} ms end to end`);
      return;
    }
    const elapsed = Date.now() - startedAt;
    const message = card.dataset.mode === "transform" ? "Streaming through Flink…" : "Streaming to dedicated sink…";
    setState(card, "running", message, `${elapsed} ms elapsed`);
    await new Promise((resolve) => setTimeout(resolve, 350));
  }
  throw new Error("No transformed record arrived within 30 seconds");
}

async function runPipeline(pipelineId) {
  const card = cards.get(pipelineId);
  const button = card.querySelector(".run-one");
  if (button.disabled) return;
  button.disabled = true;
  card.querySelector(".payloads").hidden = false;
  card.querySelector(".target-payload").textContent = "Waiting for the transformed record…";
  setState(card, "running", "Writing raw event to source…");
  const startedAt = Date.now();

  try {
    const response = await fetch(`/api/transforms/${pipelineId}/emit`, { method: "POST" });
    const body = await response.json();
    if (!response.ok) throw new Error(body.detail || "Source write failed");
    card.querySelector(".source-payload").textContent = pretty(body.source);
    setState(card, "running", "Source committed; CDC is reading WAL…");
    await pollTarget(pipelineId, body.event_id, card, startedAt);
  } catch (error) {
    setState(card, "error", "Pipeline failed", error.message);
  } finally {
    button.disabled = false;
  }
}

function createCard(pipeline, index) {
  const card = template.content.firstElementChild.cloneNode(true);
  card.dataset.pipeline = pipeline.id;
  card.dataset.mode = pipeline.mode;
  card.querySelector(".number").textContent = String(index + 1).padStart(2, "0");
  card.querySelector("h2").textContent = pipeline.title;
  card.querySelector(".purpose").textContent = pipeline.purpose;
  card.querySelector(".transform-rule").textContent = pipeline.transform;
  card.querySelector(".source-table").textContent = pipeline.source_table;
  card.querySelector(".source-topic").textContent = pipeline.source_topic;
  card.querySelector(".target-topic").textContent = pipeline.target_topic;
  card.querySelector(".target-table").textContent = pipeline.target_table;
  const optional = card.querySelector(".optional");
  if (pipeline.mode === "transform") {
    optional.classList.add("flink");
    card.querySelector(".optional-title").textContent = "Flink SQL";
    card.querySelector(".optional-detail").textContent = "stock classification + replenishment";
    card.querySelector(".target-label").textContent = "Transformed target record";
  } else {
    optional.classList.add("bypass");
    card.querySelector(".optional-title").textContent = "Bypassed";
    card.querySelector(".optional-detail").textContent = "transport only";
    card.querySelector(".target-label").textContent = "Replicated target record";
  }
  card.querySelector(".run-one").addEventListener("click", () => runPipeline(pipeline.id));
  cards.set(pipeline.id, card);
  return card;
}

async function load() {
  try {
    const response = await fetch("/api/transforms/pipelines");
    const pipelines = await response.json();
    grid.replaceChildren(...pipelines.map(createCard));
  } catch (error) {
    grid.innerHTML = `<p class="loading error-text">Could not load pipelines: ${error.message}</p>`;
  }
}

runAllButton.addEventListener("click", async () => {
  runAllButton.disabled = true;
  runAllButton.textContent = "Running five routes…";
  await Promise.all([...cards.keys()].map(runPipeline));
  runAllButton.disabled = false;
  runAllButton.textContent = "▶ Run all five pipelines";
});

load();
