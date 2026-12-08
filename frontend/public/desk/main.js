import { $, api, getJson, list, action, notify, esc } from "./client.js";

let selected;
// 记录本窗口打开/选中该反馈时看到的版本与标签（旧页面基线），用于冲突核对
let baseContext = { version: 0, label: null };
let activeConflict = null; // 当前冲突面板展示的冲突单
let activeFeedbackId = null;

const reviewerInput = $("reviewer");
reviewerInput.value = localStorage.getItem("desk_reviewer") || "";
reviewerInput.addEventListener("change", () => {
  localStorage.setItem("desk_reviewer", reviewerInput.value.trim());
});

function reviewerName() {
  return reviewerInput.value.trim() || "未署名经办人";
}

function statusBadge(status) {
  const map = {
    effective: "已生效",
    confirmed: "已确认",
    agreed: "已同意",
    conflict: "待确认建议",
    superseded: "已被更正取代",
    upheld: "未获采纳",
    open: "待核对",
    confirmed_correction: "更正已生效",
  };
  return map[status] || status;
}

function select(item) {
  selected = item.id;
  activeFeedbackId = item.id;
  baseContext = {
    version: item.version ?? (item.reviewed ? 1 : 0),
    label: item.reviewed || null,
  };
  $("result").hidden = false;
  $("prediction").textContent =
    `${item.reviewed ? "已生效标签：" + item.reviewed : item.suggested || "证据不足，待人工复核"} · 样本相似度 ${Math.round((item.score || 0) * 100)}%`;
  $("example").textContent = item.example
    ? `相近样本：${item.example}`
    : "没有相同的文本特征";
  $("label").value = item.reviewed || item.suggested || "";
}

function renderConflict(conflict, extraMessage) {
  $("conflict-section").hidden = false;
  $("conflict-panel").hidden = false;
  if (!conflict) {
    $("conflict-title").textContent = "该反馈当前没有冲突签认。";
    $("conflict-body").innerHTML = "";
    $("conflict-actions").hidden = true;
    activeConflict = null;
    return;
  }
  activeConflict = conflict;
  activeFeedbackId = conflict.feedback_id;
  $("conflict-actions").hidden = conflict.status !== "open";
  const open = conflict.status === "open";
  $("conflict-title").innerHTML =
    `冲突单 <strong>${esc(conflict.conflict_no)}</strong>（反馈 #${conflict.feedback_id}）` +
    ` · 状态：<span class="badge ${open ? "badge-open" : "badge-done"}">${statusBadge(conflict.status)}</span>` +
    ` · 当前实际生效标签：<strong class="eff-label">${esc(conflict.effective_label || "—")}</strong>` +
    (extraMessage ? `<div class="conflict-msg">${esc(extraMessage)}</div>` : "");
  const rows = (conflict.entries || conflict.signoffs || []).map((e) => {
    const effective = e.id === conflict.effective_signoff_id || e.is_effective;
    return `<article class="signoff-row ${effective ? "is-effective" : ""}">
      <div class="signoff-head">
        <strong>${esc(e.reviewer || e.signer || "经办人")}</strong>
        <span class="label-chip label-${esc(e.label)}">${esc(e.label)}</span>
        <span class="badge ${e.status === "conflict" ? "badge-open" : "badge-done"}">${statusBadge(e.status)}</span>
        ${effective ? '<span class="badge badge-effective">实际生效</span>' : ""}
      </div>
      <small>请求号 ${esc(e.request_id || "—")} ｜ 回执 ${esc(e.receipt_no || "—")} ｜ ${esc(e.created_at || "")}</small>
    </article>`;
  }).join("");
  $("conflict-body").innerHTML = rows || "<p>暂无签认明细。</p>";
}

async function openConflictByCid(cid) {
  const data = await getJson(`/api/triage/conflicts/${encodeURIComponent(cid)}`);
  renderConflict(data.conflict);
  $("conflict-section").scrollIntoView({ behavior: "smooth", block: "start" });
}

async function checkFeedback(fid, baseVersion, baseLabel) {
  const params = new URLSearchParams();
  if (baseVersion !== undefined && baseVersion !== null) params.set("base_version", String(baseVersion));
  if (baseLabel) params.set("base_label", baseLabel);
  const data = await getJson(`/api/triage/feedback/${fid}/conflict?${params.toString()}`);
  $("check-id").value = fid;
  if (data.conflict) {
    renderConflict(data.conflict, data.is_stale ? `本窗口页面基于旧状态（${data.stale_reasons.join("；") || "版本落后"}），以下为本次办理的真实结果。` : "");
  } else {
    renderConflict(null);
    $("conflict-title").textContent = `反馈 #${fid} 当前生效标签为「${data.current.label || "暂无"}」，没有冲突。`;
  }
  return data;
}

async function refreshConflicts() {
  try {
    const data = await getJson("/api/triage/conflicts?status=open");
    const box = $("conflict-list");
    if (!data.items.length) {
      box.innerHTML = '<p class="muted">没有待核对冲突。</p>';
    } else {
      box.innerHTML = data.items.map((c) => `
        <article class="conflict-card" data-cid="${c.id}">
          <div class="signoff-head">
            <strong>${esc(c.conflict_no)}</strong>
            <span class="badge badge-open">待核对</span>
            <span>生效：<strong class="eff-label">${esc(c.effective_label)}</strong></span>
          </div>
          <p class="conflict-text">${esc((c.text || "").slice(0, 80))}</p>
          <div class="controls">
            <button class="secondary" type="button" data-open-cid="${c.id}" data-testid="open-conflict-${c.id}">打开冲突核对</button>
            <small>${(c.entries || []).map((e) => `${esc(e.reviewer)}·${esc(e.label)}`).join("  vs  ")}</small>
          </div>
        </article>`).join("");
      box.querySelectorAll("[data-open-cid]").forEach((btn) => {
        btn.addEventListener("click", () => openConflictByCid(btn.getAttribute("data-open-cid")).catch((e) => notify(e.message, true)));
      });
    }
    const pending = await getJson("/api/triage/pending?kind=all");
    $("pending-summary").textContent =
      `待核对冲突 ${pending.counts.conflict} ｜ 待补核 ${pending.counts.recheck} ｜ 候选评估 ${pending.counts.evaluation}`;
  } catch (e) {
    // 列表刷新失败不打断主流程
    console.warn(e);
  }
}

async function refresh() {
  const data = await getJson("/api/triage/recent");
  if (!$("label").options.length)
    $("label").replaceChildren(
      new Option("请选择主题", ""),
      ...data.labels.map((t) => new Option(t, t)),
    );
  list(
    data.items,
    (el, row) => {
      const text = document.createElement("p");
      text.textContent = row.text;
      const line = document.createElement("div");
      line.className = "controls";
      const open = document.createElement("button");
      open.className = "secondary";
      open.type = "button";
      open.textContent = row.reviewed
        ? `查看复核 · 生效「${row.effective_label || row.reviewed}」`
        : `复核 · ${row.suggested || "待判断"}`;
      open.onclick = () => select(row);
      line.append(open);
      if (row.conflict_status === "open") {
        const badge = document.createElement("span");
        badge.className = "badge badge-open";
        badge.textContent = "冲突待核对";
        badge.setAttribute("data-testid", `row-conflict-${row.id}`);
        const check = document.createElement("button");
        check.className = "secondary";
        check.type = "button";
        check.textContent = "核对冲突";
        check.setAttribute("data-testid", `check-row-${row.id}`);
        check.onclick = () => checkFeedback(row.id, row.version ?? 0, row.reviewed || null)
          .catch((e) => notify(e.message, true));
        line.append(badge, check);
      }
      el.append(text, line);
    },
    "尚无反馈。",
  );
  await refreshConflicts();
}

action($("form"), "submit", async () => {
  const item = await api("/api/triage/predict", { text: $("message").value });
  await refresh();
  select(item);
  notify("预测已保存，可在下方确认人工主题");
});

action($("review"), "submit", async () => {
  if (!$("label").value) throw new Error("请选择确认的主题");
  const payload = {
    label: $("label").value,
    reviewer: reviewerName(),
    base_version: baseContext.version,
    base_label: baseContext.label,
  };
  const data = await api(`/api/triage/${selected}/review`, payload);
  await refresh();
  if (data.outcome === "conflict" && data.conflict) {
    renderConflict(data.conflict,
      `你的「${data.submitted_label}」已登记为待确认建议（回执 ${data.receipt_no}）；线上实际生效标签仍为「${data.effective?.label || data.reviewed}」，请核对后明确确认。`);
    notify(`检测到签认冲突：当前生效「${data.effective?.label || data.reviewed}」，未确认前不会覆盖`, true);
  } else if (data.outcome === "correction") {
    renderConflict(data.conflict);
    notify(`更正已确认，生效标签为「${data.reviewed}」，后续训练采用该版本`);
  } else {
    $("conflict-panel").hidden = true;
    notify(`复核已保存：生效标签「${data.reviewed}」，后续判断将使用该样本（签字人：${reviewerName()}）`);
  }
});

action($("check-form"), "submit", async () => {
  const fid = Number($("check-id").value);
  if (!fid) throw new Error("请输入反馈编号");
  const data = await checkFeedback(fid);
  notify(data.conflict ? `反馈 #${fid} 存在冲突核对单 ${data.conflict.conflict_no}` : `反馈 #${fid} 无冲突`);
});

async function resolveActive(choice, button) {
  if (!activeConflict) return;
  button.disabled = true;
  try {
    const data = await api(`/api/triage/conflicts/${activeConflict.id}/confirm`, {
      choice,
      reviewer: reviewerName(),
    });
    renderConflict(data.conflict);
    await refresh();
    notify(data.message || "冲突已裁决");
  } catch (e) {
    notify(e.message, true);
  } finally {
    button.disabled = false;
  }
}

$("confirm-new").addEventListener("click", (e) => resolveActive("new", e.currentTarget));
$("uphold-old").addEventListener("click", (e) => resolveActive("old", e.currentTarget));
$("recheck-conflict").addEventListener("click", async () => {
  if (!activeFeedbackId) return;
  try {
    await checkFeedback(activeFeedbackId);
    notify("已刷新该笔的真实办理结果");
  } catch (e) {
    notify(e.message, true);
  }
});

action($("writeoff-form"), "submit", async () => {
  const cid = Number($("writeoff-conflict-id").value);
  const quota = Number($("writeoff-quota").value || 1);
  if (!cid) throw new Error("请输入冲突编号");
  const round = await api("/api/triage/calibration/rounds", { quota });
  const rid = round.round.id;
  const data = await api(`/api/triage/calibration/rounds/${rid}/write-off`, { conflict_id: cid });
  $("writeoff-result").innerHTML = `
    <p>本轮名额上限 <strong>${data.quota}</strong>，接受 <strong>${data.admitted_count}</strong> 笔，剩余 ${data.remaining_slots}。</p>
    ${(data["核销结果"] || []).map((r) => `
      <article class="writeoff-row">
        <div class="signoff-head">
          <strong>${esc(r.经办人)}</strong><span class="label-chip">${esc(r.标签)}</span>
          <span class="badge ${r.是否入样 ? "badge-effective" : "badge-open"}">${r.是否入样 ? "准予入样" : "转补核"}</span>
          <span>补核结果：<strong>${esc(r.补核结果)}</strong></span>
        </div>
        <p><small>补核条件：${esc(r.补核条件)}</small></p>
      </article>`).join("")}`;
  notify(`核销完成：接受 ${data.admitted_count} 笔，其余签认已给出补核条件`);
});

// 多窗口协作时，定时刷新冲突清单，让已打开的页面能发现其他窗口刚发生的签认
setInterval(() => { refreshConflicts().catch(() => {}); }, 6000);

refresh().catch((e) => notify(e.message, true));
