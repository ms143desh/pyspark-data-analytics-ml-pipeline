/* SparkPulse dashboard client. Vanilla JS + Chart.js, no build step. */
"use strict";

const TERMINAL = ["completed", "failed"];
const POLL_MS = 5000;
const COLORS = ["#e8590c", "#1c7ed6", "#2f9e44", "#ae3ec9", "#f08c00", "#0ca678", "#e03131", "#495057"];

// ---------- helpers ----------
const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json", ...(options.headers || {}) },
    ...options,
  });
  const text = await res.text();
  const data = text ? JSON.parse(text) : null;
  if (!res.ok) {
    let msg = data && data.detail ? data.detail : `HTTP ${res.status}`;
    if (Array.isArray(msg)) msg = msg.map((d) => `${(d.loc || []).slice(-1)[0]}: ${d.msg}`).join("; ");
    throw new Error(msg);
  }
  return data;
}

function fmtBytes(n) {
  if (n === null || n === undefined) return "–";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
  return `${n.toFixed(i ? 1 : 0)} ${units[i]}`;
}

function fmtDate(iso) {
  if (!iso) return "–";
  const d = new Date(iso);
  return isNaN(d) ? esc(iso) : d.toLocaleString([], { dateStyle: "short", timeStyle: "medium" });
}

function fmtNum(v, digits = 4) {
  if (v === null || v === undefined || v === "") return "–";
  if (typeof v !== "number") return esc(v);
  if (Number.isInteger(v)) return v.toLocaleString();
  return Number(v.toFixed(digits)).toLocaleString(undefined, { maximumFractionDigits: digits });
}

function fmtDuration(s) {
  if (s === null || s === undefined) return "–";
  if (s < 60) return `${s.toFixed(1)} s`;
  return `${Math.floor(s / 60)} m ${Math.round(s % 60)} s`;
}

const badge = (status) => `<span class="badge ${esc(status)}">${esc(String(status).replace("_", " "))}</span>`;

function table(rows, columns, opts = {}) {
  if (!rows || !rows.length) return `<p class="muted">No data</p>`;
  columns = columns || Object.keys(rows[0]);
  const head = columns.map((c) => `<th>${esc(opts.labels?.[c] ?? c)}</th>`).join("");
  const body = rows.map((r) => `<tr>${columns.map((c) => `<td>${opts.render?.[c] ? opts.render[c](r[c], r) : fmtNum(r[c])}</td>`).join("")}</tr>`).join("");
  return `<table class="striped"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

const charts = {};
function chart(canvasId, config) {
  if (!window.Chart) return;
  charts[canvasId]?.destroy();
  const el = document.getElementById(canvasId);
  if (el) charts[canvasId] = new Chart(el, { ...config, options: { responsive: true, maintainAspectRatio: false, ...(config.options || {}) } });
}

function barChart(canvasId, labels, datasets, extra = {}) {
  chart(canvasId, {
    type: "bar",
    data: { labels, datasets: datasets.map((d, i) => ({ backgroundColor: COLORS[i % COLORS.length], ...d })) },
    options: { plugins: { legend: { display: datasets.length > 1 } }, ...extra },
  });
}

// ---------- upload ----------
function uploadWithProgress(target, file, onProgress) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open(target.method || "PUT", target.url);
    Object.entries(target.headers || {}).forEach(([k, v]) => xhr.setRequestHeader(k, v));
    xhr.upload.onprogress = (e) => e.lengthComputable && onProgress(Math.round((100 * e.loaded) / e.total));
    xhr.onload = () => (xhr.status >= 200 && xhr.status < 300 ? resolve() : reject(new Error(`Upload failed (HTTP ${xhr.status})`)));
    xhr.onerror = () => reject(new Error("Upload failed (network/CORS error)"));
    xhr.send(file);
  });
}

function datasetResult(ds) {
  if (ds.status === "valid") {
    const cols = ds.validation?.columns;
    return `<p class="ok">✔ <strong>${esc(ds.name)}</strong> is valid${cols ? ` (${cols.length} columns: ${esc(cols.slice(0, 8).join(", "))}${cols.length > 8 ? "…" : ""})` : ""}.
      <a href="/datasets?run=${esc(ds.id)}">Run a job →</a></p>`;
  }
  return `<p class="err">✖ <strong>${esc(ds.name)}</strong> is invalid: ${esc(ds.validation?.error || ds.status)}</p>`;
}

function initUpload(onDone) {
  const form = $("#upload-form");
  if (!form) return;
  const result = $("#upload-result");
  const progress = $("#upload-progress");
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    const file = $("#upload-file").files[0];
    if (!file) return;
    const btn = $("#upload-btn");
    btn.setAttribute("aria-busy", "true");
    btn.disabled = true;
    result.innerHTML = "";
    try {
      const signed = await api("/api/uploads/sign", {
        method: "POST",
        body: JSON.stringify({ filename: file.name, size: file.size, content_type: file.type || null }),
      });
      progress.hidden = false;
      progress.value = 0;
      await uploadWithProgress(signed.upload, file, (p) => (progress.value = p));
      result.innerHTML = `<p class="muted">Uploaded. Validating…</p>`;
      const ds = await api(`/api/datasets/${signed.dataset_id}/validate`, { method: "POST" });
      result.innerHTML = datasetResult(ds);
      form.reset();
      onDone && onDone(ds);
    } catch (err) {
      result.innerHTML = `<p class="err">✖ ${esc(err.message)}</p>`;
    } finally {
      btn.removeAttribute("aria-busy");
      btn.disabled = false;
      setTimeout(() => (progress.hidden = true), 800);
    }
  });
  loadSamples(onDone);
}

async function loadSamples(onDone) {
  const box = $("#samples-list");
  if (!box) return;
  try {
    const samples = await api("/api/samples");
    if (!samples.length) {
      box.innerHTML = `<span class="muted">No samples in storage (upload to <code>samples/</code>).</span>`;
      return;
    }
    box.innerHTML = samples.map((s) => `<button class="chip" data-key="${esc(s.key)}">${esc(s.name)} · ${fmtBytes(s.size)}</button>`).join("");
    $$("button", box).forEach((b) => b.addEventListener("click", async (e) => {
      e.preventDefault();
      b.setAttribute("aria-busy", "true");
      try {
        const ds = await api("/api/datasets/register", { method: "POST", body: JSON.stringify({ key: b.dataset.key }) });
        $("#upload-result").innerHTML = datasetResult(ds);
        onDone && onDone(ds);
      } catch (err) {
        $("#upload-result").innerHTML = `<p class="err">✖ ${esc(err.message)}</p>`;
      } finally {
        b.removeAttribute("aria-busy");
      }
    }));
  } catch (err) {
    box.innerHTML = `<span class="err">${esc(err.message)}</span>`;
  }
}

// ---------- jobs table ----------
function jobRow(j) {
  return `<tr>
    <td><a href="/jobs/${esc(j.id)}"><code>${esc(j.id)}</code></a></td>
    <td>${esc(j.dataset_name)}</td>
    <td><small>${esc(j.tasks.join(", "))}</small></td>
    <td>${badge(j.status)}</td>
    <td>${fmtDate(j.submitted_at || j.created_at)}</td>
    <td>${fmtDate(j.started_at)}</td>
    <td>${fmtDate(j.finished_at)}</td>
    <td>${fmtDuration(j.duration_s)}</td>
  </tr>`;
}

// ---------- pages ----------
const pages = {
  async index() {
    const refresh = async () => {
      try {
        const [stats, jobs] = await Promise.all([api("/api/stats"), api("/api/jobs?limit=5")]);
        const values = { datasets: stats.datasets, jobs: stats.jobs, ...stats.by_status };
        $$("[data-kpi]").forEach((el) => (el.textContent = values[el.dataset.kpi] ?? 0));
        $("#recent-jobs").innerHTML = jobs.length
          ? `<thead><tr><th>Job</th><th>Dataset</th><th>Tasks</th><th>Status</th><th>Submitted</th><th>Started</th><th>Finished</th><th>Duration</th></tr></thead><tbody>${jobs.map(jobRow).join("")}</tbody>`
          : `<tbody><tr><td class="muted">No jobs yet. Upload a dataset and run your first job.</td></tr></tbody>`;
      } catch (err) {
        $("#recent-jobs").innerHTML = `<tbody><tr><td class="err">${esc(err.message)}</td></tr></tbody>`;
      }
    };
    initUpload(refresh);
    await refresh();
    setInterval(refresh, POLL_MS);
  },

  async datasets() {
    const dialog = $("#job-dialog");
    const form = $("#job-form");
    let datasets = [];

    const openJobDialog = (ds) => {
      form.reset();
      form.dataset_id.value = ds.id;
      $("#job-dataset-name").textContent = `· ${ds.name}`;
      $("#job-error").innerHTML = "";
      const cols = ds.validation?.spark_columns || [];
      form.target.innerHTML = `<option value="">Auto-detect</option>` + cols.map((c) => `<option>${esc(c)}</option>`).join("");
      $("#columns-list").innerHTML = cols.map((c) => `<option value="${esc(c)}">`).join("");
      dialog.showModal();
    };

    const render = async () => {
      datasets = await api("/api/datasets");
      const tbody = $("#datasets-table tbody");
      tbody.innerHTML = datasets.length ? datasets.map((d) => `<tr>
          <td><strong>${esc(d.name)}</strong><br><small class="muted"><code>${esc(d.uri)}</code></small></td>
          <td>${esc(d.format)}</td>
          <td>${fmtBytes(d.size_bytes)}</td>
          <td>${badge(d.status)}${d.validation?.error ? `<br><small class="err">${esc(d.validation.error)}</small>` : ""}</td>
          <td>${d.validation?.columns ? d.validation.columns.length : (d.status === "valid" ? "schema at runtime" : "–")}</td>
          <td>${fmtDate(d.created_at)}</td>
          <td>${d.status === "valid" ? `<button class="small" data-run="${esc(d.id)}">Run job</button>`
            : `<button class="small outline secondary" data-validate="${esc(d.id)}">Re-validate</button>`}</td>
        </tr>`).join("") : `<tr><td colspan="7" class="muted">No datasets yet.</td></tr>`;
      $$("[data-run]", tbody).forEach((b) => b.addEventListener("click", () => openJobDialog(datasets.find((d) => d.id === b.dataset.run))));
      $$("[data-validate]", tbody).forEach((b) => b.addEventListener("click", async () => {
        b.setAttribute("aria-busy", "true");
        await api(`/api/datasets/${b.dataset.validate}/validate`, { method: "POST" }).catch((e) => alert(e.message));
        render();
      }));
    };

    $$(".close-dialog").forEach((b) => b.addEventListener("click", () => dialog.close()));
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const btn = $("button[type=submit]", form);
      btn.setAttribute("aria-busy", "true");
      const payload = {
        dataset_id: form.dataset_id.value,
        tasks: $$("input[name=tasks]:checked", form).map((i) => i.value),
        target: form.target.value || null,
        k: Number(form.k.value),
        group_by: form.group_by.value,
        sample_fraction: Number(form.sample_fraction.value),
        num_trees: Number(form.num_trees.value),
        elbow: form.elbow.checked,
        save_model: form.save_model.checked,
      };
      try {
        const job = await api("/api/jobs", { method: "POST", body: JSON.stringify(payload) });
        window.location.href = `/jobs/${job.id}`;
      } catch (err) {
        $("#job-error").innerHTML = `<p class="err">✖ ${esc(err.message)}</p>`;
      } finally {
        btn.removeAttribute("aria-busy");
      }
    });

    initUpload(async (ds) => { await render(); if (ds.status === "valid") openJobDialog(ds); });
    await render();
    const runId = new URLSearchParams(location.search).get("run");
    const target = runId && datasets.find((d) => d.id === runId && d.status === "valid");
    if (target) openJobDialog(target);
  },

  async jobs() {
    let filter = "";
    const refresh = async () => {
      try {
        const jobs = (await api("/api/jobs")).filter((j) => !filter || j.status === filter);
        $("#jobs-table tbody").innerHTML = jobs.length ? jobs.map(jobRow).join("")
          : `<tr><td colspan="8" class="muted">No jobs${filter ? ` with status "${esc(filter)}"` : ""}.</td></tr>`;
      } catch (err) {
        $("#jobs-table tbody").innerHTML = `<tr><td colspan="8" class="err">${esc(err.message)}</td></tr>`;
      }
    };
    $$("#status-filter .chip").forEach((b) => b.addEventListener("click", () => {
      $$("#status-filter .chip").forEach((x) => x.classList.remove("active"));
      b.classList.add("active");
      filter = b.dataset.status;
      refresh();
    }));
    await refresh();
    setInterval(refresh, POLL_MS);
  },

  async job_detail() {
    const jobId = document.body.dataset.jobId;
    let timer = null;
    const cancelBtn = $("#cancel-btn");
    cancelBtn.addEventListener("click", async () => {
      if (!confirm("Cancel this job?")) return;
      await api(`/api/jobs/${jobId}/cancel`, { method: "POST" }).catch((e) => alert(e.message));
      load();
    });

    const load = async () => {
      const { job, summary } = await api(`/api/jobs/${jobId}`);
      $("#job-status").innerHTML = badge(job.status);
      $("#job-dataset").innerHTML = `Dataset <strong>${esc(job.dataset_name)}</strong> · tasks: ${esc(job.tasks.join(", "))}
        · ${esc({ dataproc: `Dataproc job ${job.external_id || ""} on ${job.cluster || ""}`, spark_submit: `spark-submit to ${job.cluster || ""}` }[job.runner || (job.backend === "gcp" ? "dataproc" : "local")] || "local Spark")}`;
      $("#job-timeline").innerHTML = [
        ["Submitted", fmtDate(job.submitted_at)], ["Started", fmtDate(job.started_at)],
        ["Finished", fmtDate(job.finished_at)], ["Duration", fmtDuration(job.duration_s)],
        ["Engine state", esc(job.external_state || "–")],
      ].map(([k, v]) => `<div><span>${k}</span>${v}</div>`).join("");
      renderSparkLinks(job, summary);
      cancelBtn.hidden = TERMINAL.includes(job.status);
      $("#job-running").hidden = TERMINAL.includes(job.status);
      $("#job-error-box").innerHTML = job.error ? `<div class="error-box"><strong>Error:</strong> ${esc(job.error)}</div>` : "";
      if (TERMINAL.includes(job.status)) {
        clearInterval(timer);
        if (summary && summary.status === "completed") renderSummary(summary);
        renderDownloads(job);
      }
      return job;
    };
    const job = await load();
    if (!TERMINAL.includes(job.status)) timer = setInterval(() => load().catch(console.error), POLL_MS);
  },

  async benchmarks() {
    const data = await api("/api/benchmarks");
    if (!data.results || !data.results.length) {
      $("#bench-empty").hidden = false;
      return;
    }
    $("#bench-content").hidden = false;
    $("#bench-meta").textContent = [data.dataset, data.rows ? `${fmtNum(data.rows)} rows` : "", data.mode, data.generated_at ? `generated ${fmtDate(data.generated_at)}` : ""].filter(Boolean).join(" · ");
    $("#bench-table").innerHTML = table(data.results, ["task", "nodes", "config", "runs", "avg_s", "std_s", "speedup", "efficiency"], {
      labels: { avg_s: "Avg time (s)", std_s: "Std (s)" },
      render: { efficiency: (v) => `${(v * 100).toFixed(1)}%`, speedup: (v) => `${v.toFixed(2)}×` },
    }).replace(/^<table class="striped">|<\/table>$/g, "");
    const tasks = [...new Set(data.results.map((r) => r.task))];
    const nodes = [...new Set(data.results.map((r) => r.nodes))].sort((a, b) => a - b);
    const series = (key) => tasks.map((t, i) => ({
      label: t, borderColor: COLORS[i], backgroundColor: COLORS[i], tension: 0.2,
      data: nodes.map((n) => data.results.find((r) => r.task === t && r.nodes === n)?.[key] ?? null),
    }));
    const labels = nodes.map((n) => `${n} node${n > 1 ? "s" : ""}`);
    barChart("chart-time", labels, series("avg_s"), { plugins: { legend: { display: true } } });
    chart("chart-speedup", { type: "line", data: { labels, datasets: [...series("speedup"), { label: "ideal", data: nodes, borderDash: [6, 4], borderColor: "#adb5bd", pointRadius: 0 }] } });
    chart("chart-eff", { type: "line", data: { labels, datasets: series("efficiency") }, options: { scales: { y: { min: 0, max: 1.1 } } } });
  },
};

// ---------- Spark UI links (live driver UI while running, History Server afterwards) ----------
function renderSparkLinks(job, summary) {
  const box = $("#spark-links");
  if (!box) return;
  const history = (document.body.dataset.historyUrl || "").replace(/\/$/, "");
  const live = (document.body.dataset.liveUiUrl || "").replace(/\/$/, "");
  const appId = summary?.spark?.application_id || summary?.application_id;
  const links = [];
  if (job.status === "running" && live) links.push(`<a href="${esc(live)}/jobs/" target="_blank" rel="noopener">Live Spark UI ↗</a>`);
  if (history && appId) {
    const base = `${history}/history/${encodeURIComponent(appId)}`;
    links.push(`<a href="${esc(base)}/jobs/" target="_blank" rel="noopener">Spark jobs &amp; stages (history) ↗</a>`);
    links.push(`<a href="${esc(base)}/executors/" target="_blank" rel="noopener">Executors (history) ↗</a>`);
    links.push(`<small class="muted">application <code>${esc(appId)}</code></small>`);
  } else if (history && TERMINAL.includes(job.status)) {
    links.push(`<a href="${esc(history)}" target="_blank" rel="noopener">Spark History Server ↗</a>`);
  }
  box.innerHTML = links.join("");
}

// ---------- job summary rendering ----------
function card(title, body, id = "") {
  return `<article ${id ? `id="${id}"` : ""}><header class="section-title"><strong>${title}</strong></header>${body}</article>`;
}

function metrics(items) {
  return `<div class="metric-grid">${items.map(([k, v]) => `<div class="metric"><span>${esc(k)}</span><strong>${v}</strong></div>`).join("")}</div>`;
}

function renderSummary(s) {
  const out = [];
  const status = s.task_status || {};
  const statusLine = Object.entries(status).map(([t, st]) => `<code>${esc(t)}</code> ${badge(st)}${s.errors?.[t] ? ` <small class="err">${esc(s.errors[t])}</small>` : ""}`).join(" &nbsp; ");

  out.push(card("Overview", metrics([
    ["Input rows", fmtNum(s.profile?.row_count)],
    ["Rows after cleaning", fmtNum(s.rows_for_analysis)],
    ["Columns", fmtNum(s.profile?.column_count)],
    ["Target", esc(s.target || "–")],
    ["Total runtime", fmtDuration(s.duration_s)],
    ["Spark", esc(s.spark?.version || "–")],
  ]) + `<p>${statusLine}</p><div class="chart-box"><canvas id="c-timings"></canvas></div>`));

  if (s.profile) {
    const p = s.profile;
    out.push(card("1 · Dataset profile (PySpark metrics)", metrics([
      ["Rows", fmtNum(p.row_count)], ["Columns", fmtNum(p.column_count)],
      ["Missing cells", `${fmtNum(p.total_missing)} (${p.missing_cells_pct}%)`],
      ["Duplicate rows", fmtNum(p.duplicate_rows)], ["Numeric columns", fmtNum(p.numeric_columns.length)],
    ]) + `<div class="table-wrap">${table(p.columns, ["name", "type", "missing", "missing_pct", "distinct", "min", "max", "mean", "std", "median"], { labels: { missing_pct: "missing %" } })}</div>`));
  }

  if (s.cleaning) {
    const c = s.cleaning;
    out.push(card("2 · Data cleaning", metrics([
      ["Initial rows", fmtNum(c.initial_rows)], ["Final rows", fmtNum(c.final_rows)],
      ["Rows removed", `${fmtNum(c.rows_removed)} (${c.removed_pct}%)`], ["Columns dropped", fmtNum(c.dropped_columns.length)],
    ]) + `<div class="table-wrap">${table(c.steps, ["step", "description", "rows_before", "rows_after", "rows_removed"], { render: { description: (v) => `<small>${esc(v)}</small>` } })}</div>`));
  }

  if (s.supervised) {
    const m = s.supervised;
    const modelRows = Object.entries(m.models).map(([name, vals]) => ({ model: name + (name === m.best_model ? " ★" : ""), ...vals }));
    out.push(card(`3 · Supervised learning: ${esc(m.problem_type)} on <code>${esc(m.target)}</code>`,
      metrics([["Train rows", fmtNum(m.train_rows)], ["Test rows", fmtNum(m.test_rows)], ["Features", fmtNum(m.features.length)], ["Best model", esc(m.best_model)]])
      + `<div class="table-wrap">${table(modelRows)}</div><h6>Feature importance (random forest)</h6><div class="chart-box"><canvas id="c-importance"></canvas></div>`));
  }

  if (s.kmeans) {
    const k = s.kmeans;
    out.push(card(`4 · Unsupervised learning: K-Means (k = ${k.k})`,
      metrics([["Silhouette", fmtNum(k.silhouette)], ["WSSSE", fmtNum(k.wssse, 2)], ["Iterations", fmtNum(k.iterations)], ["Rows", fmtNum(k.rows)]])
      + `<div class="grid"><div class="chart-box"><canvas id="c-clusters"></canvas></div>${k.elbow ? `<div class="chart-box"><canvas id="c-elbow"></canvas></div>` : ""}</div>
      <h6>Cluster profiles (feature means)</h6><div class="table-wrap">${table(k.cluster_profiles)}</div>`));
  }

  if (s.feature_analysis) {
    const f = s.feature_analysis;
    out.push(card("5 · Feature analysis: correlations",
      `<div class="grid"><div>${f.target_correlations ? `<h6>Correlation with target</h6>${table(f.target_correlations)}` : ""}</div>
       <div><h6>Strongest feature pairs</h6>${table(f.top_pairs)}</div></div>
       <details><summary>Full correlation matrix</summary><div class="table-wrap">${table(f.matrix)}</div></details>`));
  }

  if (s.aggregation) {
    const tables = s.aggregation.tables;
    const names = Object.keys(tables);
    out.push(card(`6 · Aggregations (${esc(s.aggregation.mode)})`,
      `<div class="chart-box"><canvas id="c-agg"></canvas></div>` + names.map((n) => `<details ${n === names[0] ? "open" : ""}><summary>${esc(n)}</summary><div class="table-wrap">${table(tables[n])}</div></details>`).join("")));
  }

  $("#job-results").innerHTML = out.join("");

  const t = s.timings || {};
  barChart("c-timings", Object.keys(t), [{ label: "seconds", data: Object.values(t) }], { indexAxis: "y" });
  if (s.supervised) {
    const imp = s.supervised.feature_importance.slice(0, 12);
    barChart("c-importance", imp.map((x) => x.feature), [{ label: "importance", data: imp.map((x) => x.importance) }], { indexAxis: "y" });
  }
  if (s.kmeans) {
    barChart("c-clusters", s.kmeans.cluster_sizes.map((c) => `cluster ${c.cluster}`), [{ label: "rows", data: s.kmeans.cluster_sizes.map((c) => c.size) }]);
    if (s.kmeans.elbow) {
      chart("c-elbow", { type: "line", data: { labels: s.kmeans.elbow.map((e) => `k=${e.k}`), datasets: [
        { label: "silhouette", data: s.kmeans.elbow.map((e) => e.silhouette), borderColor: COLORS[0], yAxisID: "y" },
        { label: "WSSSE", data: s.kmeans.elbow.map((e) => e.wssse), borderColor: COLORS[1], yAxisID: "y1" },
      ] }, options: { scales: { y1: { position: "right", grid: { drawOnChartArea: false } } } } });
    }
  }
  if (s.aggregation) {
    const [name] = Object.keys(s.aggregation.tables);
    const rows = s.aggregation.tables[name] || [];
    if (rows.length) {
      const keys = Object.keys(rows[0]);
      const labelKey = keys[0];
      const valueKey = keys.find((k) => k === "trips" || k === "count") || keys[1];
      barChart("c-agg", rows.map((r) => String(r[labelKey])), [{ label: `${valueKey} by ${labelKey}`, data: rows.map((r) => r[valueKey]) }], { plugins: { legend: { display: true } } });
    }
  }
}

async function renderDownloads(job) {
  try {
    const files = await api(`/api/jobs/${job.id}/outputs`);
    if (!files.length) return;
    $("#downloads-card").hidden = false;
    $("#output-uri").innerHTML = `<code>${esc(job.output_uri)}</code>`;
    $("#downloads-table tbody").innerHTML = files.map((f) => `<tr>
      <td><code>${esc(f.path)}</code></td>
      <td>${fmtBytes(f.size)}${f.kind === "folder" ? ` · ${f.files} files` : ""}</td>
      <td>${f.url ? `<a href="${esc(f.url)}" download>Download</a>` : `<small class="muted">${esc(f.uri)}</small>`}</td>
    </tr>`).join("");
  } catch (err) {
    console.error(err);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  const page = document.body.dataset.page;
  if (pages[page]) pages[page]().catch((err) => console.error(err));
});
