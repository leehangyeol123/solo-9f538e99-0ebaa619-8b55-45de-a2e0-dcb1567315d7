const $ = (id) => document.getElementById(id);

function renderStatus(status) {
  $("phase").textContent = { idle: "初始（未开始）", migrating: "迁槽进行中", committed: "已提交切换" }[status.phase] || status.phase;
  $("phase").className = "pill " + status.phase;
  $("slot").textContent = status.slot;
  $("owner").textContent = status.owner;
  $("timeout").textContent = status.read_timeout_ms + " ms";

  const nodes = $("nodes");
  nodes.innerHTML = "";
  for (const [name, addr] of Object.entries(status.nodes)) {
    const div = document.createElement("div");
    div.className = "node" + (status.owner === name ? " owner" : "");
    div.innerHTML = `<strong>${name}</strong> <span class="dim">${addr}</span>`;
    nodes.appendChild(div);
  }

  const keys = $("keys");
  keys.innerHTML = "";
  for (const key of status.sample_keys) {
    const li = document.createElement("li");
    li.textContent = key + (status.copied.includes(key) ? "  ✔ 已搬" : "  · 未搬");
    if (status.copied.includes(key)) li.classList.add("copied");
    keys.appendChild(li);
  }

  const log = $("log");
  log.innerHTML = "";
  for (const line of status.migration_log.slice().reverse()) {
    const li = document.createElement("li");
    li.textContent = line;
    log.appendChild(li);
  }

  $("btn-commit").disabled = status.phase === "committed" || status.copied.length === 0;
  $("btn-migrate").disabled = status.sample_keys.every((k) => status.copied.includes(k));
  // Keep whatever budget the user typed; only adopt the server default on first load.
  if (!$("timeout-input").dataset.touched) {
    $("timeout-input").value = status.read_timeout_ms;
  }
}

async function refresh() {
  const res = await fetch("/api/status");
  renderStatus(await res.json());
}

async function postJSON(url, body) {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  return res.json();
}

const MODE_LABELS = {
  mget: "MGET 合并",
  get: "GET 逐键",
  "mget+get": "MGET→GET 核验",
};
const MODE_CLS = {
  mget: "mget",
  get: "get",
  "mget+get": "mget-get",
};

function hopClass(hop) {
  const kind = hop.split(" ")[0];
  if (kind === "ASK" || kind === "ASKING" || kind === "MOVED") return kind;
  if (kind === "MGET") return "mget";
  if (kind === "GET") return "get";
  if (kind === "TRYAGAIN") return "tryagain";
  if (kind === "ERROR") return "error";
  return "direct";
}

function hopsCell(hops, servedBy) {
  const wrap = document.createElement("div");
  wrap.className = "hops";
  if (!hops.length) {
    const tag = document.createElement("span");
    tag.className = "hop direct";
    tag.textContent = "直达 " + (servedBy || "?");
    wrap.appendChild(tag);
  }
  for (const hop of hops) {
    const tag = document.createElement("span");
    tag.className = "hop " + hopClass(hop);
    tag.textContent = hop;
    wrap.appendChild(tag);
  }
  if (hops.length && servedBy) {
    const tag = document.createElement("span");
    tag.className = "hop direct";
    tag.textContent = "应答于 " + servedBy;
    wrap.appendChild(tag);
  }
  return wrap;
}

function renderRead(payload) {
  const summary = $("summary");
  summary.classList.remove("hidden");
  if (!payload.ok) {
    summary.innerHTML = `<span class="error-text">${payload.error || "请求失败"}</span>`;
    $("results").classList.add("hidden");
    return;
  }
  const s = payload.summary;
  const stat = (label, value, cls) =>
    `<span>${label} <b${cls ? ` class="${cls}"` : ""}>${value}</b></span>`;
  const bits = [
    stat("共", s.requested + " 键"),
    stat("命中", s.hit, "ok"),
    stat("不存在", s.miss, "muted"),
    stat("超时", s.timeout, "timeout"),
    stat("错误", s.error, "err"),
    stat("实发 MGET", s.mget_count, "mget"),
    stat("实发 GET", s.get_count, "get"),
  ];
  if (s.tryagain_count) bits.push(stat("TRYAGAIN", s.tryagain_count, "tryagain"));
  if (s.asking_count) bits.push(stat("ASKING", s.asking_count, "ask"));
  bits.push(
    stat("新开连接", s.connections, "conn"),
    stat("槽分组", s.slot_groups ?? s.distinct_slots.length),
    stat("槽", s.distinct_slots.map((v) => "slot " + v).join(" / ")),
    stat("耗时", s.elapsed_ms + " ms"),
    stat("时限", s.timeout_ms + " ms"),
  );
  summary.innerHTML = bits.join(" | ");

  const tbody = $("results").querySelector("tbody");
  tbody.innerHTML = "";
  payload.results.forEach((r, i) => {
    const tr = document.createElement("tr");

    const idxTd = document.createElement("td");
    idxTd.className = "dim";
    idxTd.textContent = String(i + 1);

    const keyTd = document.createElement("td");
    keyTd.textContent = r.key;
    if (payload.results.some((o, j) => j !== i && o.key === r.key)) {
      const dup = document.createElement("span");
      dup.className = "dup-tag";
      dup.textContent = "重复键";
      keyTd.appendChild(document.createElement("br"));
      keyTd.appendChild(dup);
    }

    const slotTd = document.createElement("td");
    slotTd.textContent = r.slot;

    const statusTd = document.createElement("td");
    const badge = document.createElement("span");
    badge.className = "badge " + r.status;
    badge.textContent = { hit: "命中", miss: "不存在", timeout: "超时", error: "错误" }[r.status] || r.status;
    statusTd.appendChild(badge);

    const modeTd = document.createElement("td");
    const mode = document.createElement("span");
    mode.className = "mode-tag " + (MODE_CLS[r.mode] || "none");
    mode.textContent = MODE_LABELS[r.mode] || "—";
    modeTd.appendChild(mode);

    const valueTd = document.createElement("td");
    if (r.status === "hit") {
      valueTd.innerHTML = `<span class="value">${String(r.value).replace(/[<&]/g, (c) => ({ "<": "&lt;", "&": "&amp;" }[c]))}</span>`;
    } else if (r.status === "miss") {
      valueTd.innerHTML = '<span class="dim">(nil)</span>';
    } else {
      valueTd.innerHTML = `<span class="error-text">${r.error || "已超过总时限"}</span>`;
    }

    const hopsTd = document.createElement("td");
    hopsTd.appendChild(hopsCell(r.hops, r.served_by));

    const connTd = document.createElement("td");
    connTd.textContent = r.connections;

    tr.append(idxTd, keyTd, slotTd, statusTd, modeTd, valueTd, hopsTd, connTd);
    tbody.appendChild(tr);
  });
  $("results").classList.remove("hidden");
  if (payload.status) renderStatus(payload.status);
}

$("read-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const raw = $("keys-input").value;
  const keys = raw.split(/[\n,]/).map((k) => k.trim()).filter(Boolean);
  const timeout = Number($("timeout-input").value) || 1500;
  renderRead(await postJSON("/api/read", { keys, timeout_ms: timeout }));
});

$("timeout-input").addEventListener("input", (event) => {
  event.target.dataset.touched = "1";
});

$("btn-migrate").addEventListener("click", async () => {
  const payload = await postJSON("/api/migrate-next");
  if (payload.status) renderStatus(payload.status);
  if (!payload.ok) alert("迁移失败: " + payload.error);
});

$("btn-commit").addEventListener("click", async () => {
  const payload = await postJSON("/api/commit-slot");
  if (payload.status) renderStatus(payload.status);
  if (!payload.ok) alert("提交失败: " + payload.error);
});

$("btn-reset").addEventListener("click", async () => {
  const payload = await postJSON("/api/reset");
  if (payload.status) renderStatus(payload.status);
  if (!payload.ok) alert("重置失败: " + payload.error);
});

refresh();
