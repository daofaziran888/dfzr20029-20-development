"""并发签认冲突核对与训练入样治理。

本模块在 ``app.triage_feature`` 的反馈库之上补齐人工复核最缺失的能力：

1. 同一条反馈（``feedback.id``）的多份签认全部留痕，带请求号/回执号与幂等键；
2. 后到的旧页面提交与已生效签认标签冲突时，只生成“冲突核对单 + 待确认建议”，
   不覆盖线上生效标签，也不让未确认建议进入训练语料；
3. 只有经显式确认的更正才生成新的有效人工意见，先前经办人的职责在版本链上保留；
4. 冲突核对结果同步到模型待复核清单（``queue_items`` 与 ``/pending``）；
5. 并发签回的训练规则/阈值公开，核销阶段按本轮校准名额上限判定入样，
   并对每一份真实签认分别给出补核条件与结果；
6. 候选评估取样后标签变更时，支持“保留取样并附更正”与“退出样本后补评”
   两种处置（签字人、待复查项不同），评估回调带版本围栏，旧回调不能回写生效值。

所有写操作都在 ``BEGIN IMMEDIATE`` 事务内完成，SQLite 级别的串行化保证并发提交
不会丢失裁决；相同请求号/内容指纹的重试返回同一次裁决快照。
"""
from __future__ import annotations

import hashlib
import json
import secrets
import sqlite3
from datetime import datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Request

router = APIRouter(prefix="/api/triage", tags=["签认冲突核对"])

LABELS = ["正面", "负面", "中性"]

#: 训练采用的规则与阈值（与 triage_feature.classify 的判定保持一致）。
TRAINING_RULES: dict[str, Any] = {
    "policy_version": "conflict-reconcile-v1",
    "labels": LABELS,
    "classify": {
        "similarity_threshold": 0.15,
        "margin_threshold": 0.04,
        "rule": "best_cosine >= 0.15 且与次优差距 >= 0.04 才给确定标签，否则弃权转人工",
    },
    "conflict": {
        "identity_key": "feedback_id（同一条反馈；相邻编号不构成同一笔）",
        "detection": "提交标签与当前已生效标签不一致即判定冲突",
        "precedence": "首个已生效签认优先；后到页面不得仅凭新时间覆盖先前经办人",
        "correction": "冲突建议必须经显式确认后才生成新的有效人工意见",
        "idempotency": "同一请求号或同一签认内容指纹的重试找回同一次裁决",
    },
    "training_input": {
        "admit_only": "effective_confirmed_signoff",
        "rule": "只有实际生效且已确认的标签进入 predict 语料；冲突中未获确认的建议不入样",
    },
    "calibration": {
        "default_quota": 1,
        "quota_is_hard_cap": True,
        "order": "当前生效版本优先，其次签认先后（id 升序）",
        "write_off": "核销时按本轮名额上限依次接受；超出名额或证据不在入样范围的签认转补核",
    },
    "evaluation": {
        "dispositions": ["attach_correction", "exit_and_rerun"],
        "callback_fence": "回调携带取样版本；版本落后于当前生效版本的写回一律拒绝",
    },
}

# 冲突状态机
CONFLICT_OPEN = "open"
CONFLICT_CONFIRMED = "confirmed"      # 显式确认了后来的更正
CONFLICT_UPHELD = "upheld"            # 维持先前生效版本

# 签认状态
SIG_EFFECTIVE = "effective"
SIG_AGREED = "agreed"
SIG_CONFLICT = "conflict"              # 冲突中未确认的建议
SIG_CONFIRMED = "confirmed"            # 建议已被显式确认（随后成为生效版本）
SIG_SUPERSEDED = "superseded"         # 被明确更正取代的旧生效意见
SIG_UPHELD = "upheld"                 # 冲突裁决中未被采纳的一方


# --------------------------------------------------------------------------- #
# 存储
# --------------------------------------------------------------------------- #
def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _today() -> str:
    return datetime.now().strftime("%Y%m%d")


def connect() -> sqlite3.Connection:
    """打开反馈库连接并确保冲突治理表结构就绪。"""
    from app.triage_feature import connect as connect_feedback

    db = connect_feedback()  # 已创建 feedback 表，row_factory=Row
    db.row_factory = sqlite3.Row
    db.isolation_level = None  # 显式事务
    db.execute("PRAGMA busy_timeout=10000")
    db.execute("PRAGMA foreign_keys=ON")
    ensure_schema(db)
    return db


def ensure_schema(db: sqlite3.Connection) -> None:
    cols = {r["name"] for r in db.execute("PRAGMA table_info(feedback)")}
    migrations = {
        "effective_label": "TEXT",
        "effective_signoff_id": "INTEGER",
        "version": "INTEGER NOT NULL DEFAULT 0",
        "conflict_id": "INTEGER",
        "updated_at": "TEXT",
    }
    for name, ddl in migrations.items():
        if name not in cols:
            db.execute(f"ALTER TABLE feedback ADD COLUMN {name} {ddl}")
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS signoffs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            signoff_no TEXT UNIQUE,
            receipt_no TEXT UNIQUE,
            request_id TEXT UNIQUE,
            fingerprint TEXT UNIQUE,
            feedback_id INTEGER NOT NULL,
            text TEXT,
            reviewer TEXT,
            shift TEXT,
            label TEXT NOT NULL,
            base_label TEXT,
            base_version INTEGER,
            kind TEXT NOT NULL DEFAULT 'signoff',
            status TEXT NOT NULL,
            conflict_id INTEGER,
            parent_signoff_id INTEGER,
            note TEXT,
            confidence_correction REAL,
            created_at TEXT,
            confirmed_at TEXT,
            confirmed_by TEXT,
            response_snapshot TEXT,
            extra TEXT
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS conflicts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            conflict_no TEXT UNIQUE,
            feedback_id INTEGER NOT NULL,
            text TEXT,
            status TEXT NOT NULL,
            rule TEXT,
            resolution TEXT,
            effective_signoff_id INTEGER,
            effective_label TEXT,
            quota_round_id INTEGER,
            created_at TEXT,
            resolved_at TEXT,
            detail TEXT
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS queue_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue_no TEXT UNIQUE,
            kind TEXT NOT NULL,
            ref_id INTEGER,
            feedback_id INTEGER,
            title TEXT,
            status TEXT,
            assignee TEXT,
            signer TEXT,
            reason TEXT,
            pending_items TEXT,
            created_at TEXT,
            updated_at TEXT,
            UNIQUE(kind, ref_id)
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS calibration_rounds (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            round_no TEXT UNIQUE,
            quota INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'open',
            rule_json TEXT,
            note TEXT,
            admitted_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT,
            settled_at TEXT
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS calibration_entries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            round_id INTEGER NOT NULL,
            signoff_id INTEGER NOT NULL,
            conflict_id INTEGER,
            feedback_id INTEGER NOT NULL,
            reviewer TEXT,
            label TEXT,
            is_effective INTEGER NOT NULL DEFAULT 0,
            evidence_in_scope INTEGER NOT NULL DEFAULT 0,
            decision TEXT,
            admitted INTEGER NOT NULL DEFAULT 0,
            quota_rank INTEGER,
            recheck_condition TEXT,
            recheck_result TEXT,
            recheck_status TEXT,
            created_at TEXT,
            UNIQUE(round_id, signoff_id)
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS evaluations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            eval_no TEXT UNIQUE,
            feedback_id INTEGER NOT NULL,
            text TEXT,
            evaluator TEXT,
            signer TEXT,
            sampled_label TEXT,
            sample_version INTEGER NOT NULL DEFAULT 0,
            sampled_signoff_id INTEGER,
            callback_token TEXT,
            status TEXT NOT NULL DEFAULT 'sampled',
            disposition TEXT,
            sample_retained INTEGER NOT NULL DEFAULT 0,
            paused INTEGER NOT NULL DEFAULT 0,
            rerun_of INTEGER,
            result_label TEXT,
            last_callback TEXT,
            pending_rechecks TEXT,
            correction_json TEXT,
            resume_context TEXT,
            created_at TEXT,
            sampled_at TEXT,
            paused_at TEXT,
            resumed_at TEXT,
            confirmed_at TEXT,
            decided_at TEXT
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS conflict_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            conflict_id INTEGER,
            feedback_id INTEGER NOT NULL,
            event_type TEXT NOT NULL,
            actor TEXT,
            label TEXT,
            detail TEXT,
            created_at TEXT
        )
        """
    )


# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #
def _pick(payload: dict[str, Any], keys: list[str], default: Any = None) -> Any:
    for key in keys:
        if key in payload and payload[key] is not None and str(payload[key]).strip() != "":
            return payload[key]
    return default


def _as_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return None


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "y", "on", "确认", "是", "真"}


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def _json_loads(value: Any, default: Any = None) -> Any:
    if not value:
        return default
    try:
        return json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return default


def _fingerprint(feedback_id: int, label: str, reviewer: str, base_label: str | None,
                 base_version: int | None, shift: str | None) -> str:
    raw = json.dumps(
        [feedback_id, label, reviewer, base_label or "", base_version if base_version is not None else -1, shift or ""],
        ensure_ascii=False, sort_keys=True,
    )
    return "fp_" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def _seq(db: sqlite3.Connection, table: str) -> int:
    return int(db.execute(f"SELECT COALESCE(MAX(id), 0) + 1 FROM {table}").fetchone()[0])


def _signoff_view(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    d = dict(row)
    extra = _json_loads(d.get("extra"), {}) or {}
    reviewer = d.get("reviewer") or "未署名经办人"
    label = d.get("label")
    status = d.get("status")
    view = {
        "id": d.get("id"),
        "signoff_id": d.get("signoff_no"),
        "signoff_no": d.get("signoff_no"),
        "request_id": d.get("request_id"),
        "request_no": d.get("request_id"),
        "receipt_no": d.get("receipt_no"),
        "receipt": {
            "receipt_no": d.get("receipt_no"),
            "request_id": d.get("request_id"),
            "signoff_no": d.get("signoff_no"),
            "issued_at": d.get("created_at"),
            "feedback_id": d.get("feedback_id"),
            "label": label,
            "reviewer": reviewer,
            "status": status,
        },
        "feedback_id": d.get("feedback_id"),
        "item_id": d.get("feedback_id"),
        "text": d.get("text"),
        "label": label,
        "opinion": label,
        "reviewed": label if status in (SIG_EFFECTIVE, SIG_CONFIRMED) else None,
        "reviewer": reviewer,
        "signer": reviewer,
        "operator": reviewer,
        "annotator": reviewer,
        "handler": reviewer,
        "shift": d.get("shift"),
        "base_label": d.get("base_label"),
        "base_version": d.get("base_version"),
        "kind": d.get("kind"),
        "status": status,
        "state": status,
        "is_effective": status == SIG_EFFECTIVE,
        "effective": status == SIG_EFFECTIVE,
        "applied": status == SIG_EFFECTIVE,
        "conflict_id": d.get("conflict_id"),
        "parent_signoff_id": d.get("parent_signoff_id"),
        "note": d.get("note"),
        "confidence_correction": d.get("confidence_correction"),
        "created_at": d.get("created_at"),
        "request_time": d.get("created_at"),
        "confirmed_at": d.get("confirmed_at"),
        "confirmed_by": d.get("confirmed_by"),
        **(extra if isinstance(extra, dict) else {}),
    }
    return view


def _event(db: sqlite3.Connection, conflict_id: int | None, feedback_id: int,
           event_type: str, actor: str | None = None, label: str | None = None,
           detail: Any = None) -> None:
    db.execute(
        "INSERT INTO conflict_events(conflict_id, feedback_id, event_type, actor, label, detail, created_at)"
        " VALUES(?,?,?,?,?,?,?)",
        (conflict_id, feedback_id, event_type, actor, label,
         detail if isinstance(detail, str) else _json_dumps(detail or {}), _now()),
    )


def _queue_upsert(db: sqlite3.Connection, *, kind: str, ref_id: int, feedback_id: int,
                  title: str, status: str, assignee: str | None, signer: str | None,
                  reason: str, pending_items: list[Any] | None = None) -> None:
    existing = db.execute(
        "SELECT id, queue_no FROM queue_items WHERE kind=? AND ref_id=?", (kind, ref_id)
    ).fetchone()
    items_json = _json_dumps(pending_items or [])
    if existing:
        db.execute(
            "UPDATE queue_items SET feedback_id=?, title=?, status=?, assignee=?, signer=?,"
            " reason=?, pending_items=?, updated_at=? WHERE id=?",
            (feedback_id, title, status, assignee, signer, reason, items_json, _now(), existing["id"]),
        )
    else:
        seq = _seq(db, "queue_items")
        db.execute(
            "INSERT INTO queue_items(queue_no, kind, ref_id, feedback_id, title, status, assignee,"
            " signer, reason, pending_items, created_at, updated_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (f"Q-{_today()}-{seq:04d}", kind, ref_id, feedback_id, title, status, assignee,
             signer, reason, items_json, _now(), _now()),
        )


def _effective_snapshot(db: sqlite3.Connection, feedback_id: int) -> dict[str, Any] | None:
    row = db.execute("SELECT * FROM feedback WHERE id=?", (feedback_id,)).fetchone()
    if not row:
        return None
    signoff = None
    if row["effective_signoff_id"]:
        signoff = db.execute("SELECT * FROM signoffs WHERE id=?", (row["effective_signoff_id"],)).fetchone()
    return {
        "feedback_id": feedback_id,
        "id": feedback_id,
        "text": row["text"],
        "suggested": row["suggested"],
        "score": row["score"],
        "label": row["reviewed"],
        "effective_label": row["effective_label"] or row["reviewed"],
        "reviewed": row["reviewed"],
        "version": row["version"] or 0,
        "effective_signoff_id": row["effective_signoff_id"],
        "effective_reviewer": signoff["reviewer"] if signoff else None,
        "conflict_id": row["conflict_id"],
        "updated_at": row["updated_at"],
    }


def _conflict_detail(db: sqlite3.Connection, conflict_id: int) -> dict[str, Any] | None:
    c = db.execute("SELECT * FROM conflicts WHERE id=?", (conflict_id,)).fetchone()
    if not c:
        return None
    entries = _conflict_entries(db, conflict_id)
    events = [
        dict(r)
        for r in db.execute(
            "SELECT event_type, actor, label, detail, created_at FROM conflict_events"
            " WHERE conflict_id=? ORDER BY id",
            (conflict_id,),
        ).fetchall()
    ]
    effective = _effective_snapshot(db, c["feedback_id"])
    return {
        "id": c["id"],
        "conflict_id": c["id"],
        "conflict_no": c["conflict_no"],
        "feedback_id": c["feedback_id"],
        "item_id": c["feedback_id"],
        "text": c["text"],
        "status": c["status"],
        "state": c["status"],
        "rule": c["rule"],
        "resolution": c["resolution"],
        "effective_signoff_id": c["effective_signoff_id"],
        "effective_label": c["effective_label"],
        "effective": effective,
        "created_at": c["created_at"],
        "resolved_at": c["resolved_at"],
        "entries": entries,
        "signoffs": entries,
        "claims": [
            {
                "signoff_id": e["id"],
                "signoff_no": e["signoff_no"],
                "request_id": e["request_id"],
                "receipt_no": e["receipt_no"],
                "reviewer": e["reviewer"],
                "signer": e["signer"],
                "label": e["label"],
                "status": e["status"],
                "is_effective": e["id"] == c["effective_signoff_id"] or e["is_effective"],
                "created_at": e["created_at"],
                "base_label": e["base_label"],
                "base_version": e["base_version"],
            }
            for e in entries
        ],
        "timeline": events,
        "queue_synced": True,
    }


def _find_conflict_for_feedback(db: sqlite3.Connection, feedback_id: int,
                               status: str | None = CONFLICT_OPEN) -> sqlite3.Row | None:
    if status:
        return db.execute(
            "SELECT * FROM conflicts WHERE feedback_id=? AND status=?"
            " ORDER BY id DESC LIMIT 1",
            (feedback_id, status),
        ).fetchone()
    return db.execute(
        "SELECT * FROM conflicts WHERE feedback_id=? ORDER BY id DESC LIMIT 1", (feedback_id,)
    ).fetchone()


def _find_signoff(db: sqlite3.Connection, key: str) -> sqlite3.Row | None:
    if key is None:
        return None
    key = str(key).strip()
    if key.isdigit():
        row = db.execute("SELECT * FROM signoffs WHERE id=?", (int(key),)).fetchone()
        if row:
            return row
    return db.execute(
        "SELECT * FROM signoffs WHERE request_id=? OR signoff_no=? OR receipt_no=?",
        (key, key, key),
    ).fetchone()


# --------------------------------------------------------------------------- #
# 核心：签认提交（幂等 + 冲突核对）
# --------------------------------------------------------------------------- #
class ConflictError(HTTPException):
    def __init__(self, status_code: int, message: str, **extra: Any):
        super().__init__(status_code=status_code, detail=message)
        self.extra = extra


def submit_signoff(payload: dict[str, Any]) -> dict[str, Any]:
    """处理一次人工签认；这是旧版 ``/api/triage/{id}/review`` 与新 ``/signoffs`` 的共同入口。"""
    if not isinstance(payload, dict):
        raise ConflictError(422, "请求体必须是 JSON 对象")

    feedback_id = _as_int(_pick(payload, ["feedback_id", "item_id", "id", "feedbackId"]))
    text_hint = _pick(payload, ["text"])
    label = str(_pick(payload, ["label", "sentiment", "human_label", "人工标注", "研判标签", "意见标签"], "") or "").strip()
    if label not in LABELS:
        raise ConflictError(422, f"未知情感类别：{label or '空'}")

    reviewer = str(
        _pick(payload, ["reviewer", "operator", "signer", "annotator", "user", "name",
                         "经办人", "签字人", "标注人", "研判人", "处理人"], "未署名经办人")
    ).strip()
    shift = _pick(payload, ["shift", "班次"])
    note = _pick(payload, ["note", "remark", "备注", "意见"])
    confidence = _pick(payload, ["confidence_correction", "confidence", "置信度修正"])
    client_key = _pick(payload, ["request_id", "idempotency_key", "client_request_id",
                                 "dedup_key", "request_no", "idempotencyKey", "幂等键"])
    base_label = _pick(payload, ["base_label", "expected_label", "page_label", "old_label",
                                 "baseLabel", "current_label", "页面标签"])
    base_label = str(base_label).strip() if base_label is not None else None
    base_version = _as_int(_pick(payload, ["base_version", "expected_version", "baseVersion",
                                           "version", "revision", "页面版本"]))
    action = str(_pick(payload, ["action"], "") or "").strip().lower()
    explicit_confirm = _truthy(_pick(payload, ["confirm", "confirmed", "is_confirmed",
                                               "explicit_confirmation", "confirm_correction",
                                               "resolve", "resolve_conflict", "确认更正"])) or action in {
        "confirm", "confirm_correction", "resolve_conflict", "confirm_resolution", "确认", "确认更正"
    }
    conflict_ref = _pick(payload, ["conflict_id", "conflictId", "conflict_no", "冲突编号"])

    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        if feedback_id is None and text_hint:
            row = db.execute(
                "SELECT id FROM feedback WHERE text=? ORDER BY id DESC LIMIT 1", (str(text_hint),)
            ).fetchone()
            if row:
                feedback_id = row["id"]
        if feedback_id is None:
            db.rollback()
            raise ConflictError(422, "缺少反馈编号 feedback_id")

        fb = db.execute("SELECT * FROM feedback WHERE id=?", (feedback_id,)).fetchone()
        if not fb:
            db.rollback()
            raise ConflictError(404, "反馈不存在")

        # ---- 幂等：请求号或内容指纹命中已处理的签认，找回同一次裁决 ----
        replay_row = None
        if client_key:
            replay_row = db.execute("SELECT * FROM signoffs WHERE request_id=?", (str(client_key),)).fetchone()
        fingerprint = _fingerprint(feedback_id, label, reviewer, base_label, base_version,
                                   str(shift) if shift else None)
        if replay_row is None:
            replay_row = db.execute("SELECT * FROM signoffs WHERE fingerprint=?", (fingerprint,)).fetchone()
        if replay_row is not None:
            snapshot = _json_loads(replay_row["response_snapshot"], None)
            db.commit()
            if isinstance(snapshot, dict):
                snapshot["idempotent_replay"] = True
                snapshot["replayed"] = True
                snapshot["replay_request_id"] = replay_row["request_id"]
                return snapshot
            return _envelope_from_signoff(
                db, replay_row, outcome="replayed",
                applied=replay_row["status"] == SIG_EFFECTIVE, replayed=True)

        now = _now()
        seq = _seq(db, "signoffs")
        signoff_no = f"SIGN-{_today()}-{seq:04d}"
        receipt_no = f"RCPT-{_today()}-{seq:04d}"
        request_id = str(client_key) if client_key else f"REQ-{secrets.token_hex(8).upper()}"

        cur_label = fb["reviewed"]
        cur_version = fb["version"] or 0
        cur_signoff_id = fb["effective_signoff_id"]

        conflict_row = None
        if conflict_ref is not None:
            conflict_row = db.execute(
                "SELECT * FROM conflicts WHERE id=? OR conflict_no=?",
                (_as_int(conflict_ref) or -1, str(conflict_ref)),
            ).fetchone()
            if conflict_row and conflict_row["feedback_id"] != feedback_id:
                # 冲突编号与反馈不匹配：不允许跨笔挂载（相邻编号也不会误触发）。
                db.rollback()
                raise ConflictError(422, "冲突编号与反馈编号不匹配")

        # ---- 情形 1：首签，直接生效 ----
        if cur_label is None:
            cursor = db.execute(
                "INSERT INTO signoffs(signoff_no,receipt_no,request_id,fingerprint,feedback_id,text,"
                "reviewer,shift,label,base_label,base_version,kind,status,note,confidence_correction,"
                "created_at,confirmed_at,response_snapshot,extra)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (signoff_no, receipt_no, request_id, fingerprint, feedback_id, fb["text"], reviewer,
                 shift, label, base_label, base_version, "initial", SIG_EFFECTIVE, note,
                 float(confidence) if confidence is not None else None, now, now, None,
                 _json_dumps({"source": "review"})),
            )
            sid = cursor.lastrowid
            db.execute(
                "UPDATE feedback SET reviewed=?, effective_label=?, effective_signoff_id=?,"
                " version=?, confidence_correction=?, updated_at=? WHERE id=?",
                (label, label, sid, cur_version + 1,
                 float(confidence) if confidence is not None else fb["confidence_correction"], now, feedback_id),
            )
            _event(db, None, feedback_id, "signoff_effective", reviewer, label,
                   {"signoff_id": sid, "receipt_no": receipt_no, "request_id": request_id})
            db.commit()
            row = db.execute("SELECT * FROM signoffs WHERE id=?", (sid,)).fetchone()
            env = _envelope_from_signoff(db, row, outcome="effective", applied=True)
            _store_snapshot(db, sid, env)
            db.commit()
            return env

        # ---- 情形 2：标签一致，属于并发同意，不构成冲突 ----
        if cur_label == label:
            cursor = db.execute(
                "INSERT INTO signoffs(signoff_no,receipt_no,request_id,fingerprint,feedback_id,text,"
                "reviewer,shift,label,base_label,base_version,kind,status,note,confidence_correction,"
                "created_at,confirmed_at,response_snapshot,extra)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (signoff_no, receipt_no, request_id, fingerprint, feedback_id, fb["text"], reviewer,
                 shift, label, base_label, base_version, "concurrent", SIG_AGREED, note,
                 float(confidence) if confidence is not None else None, now, now, None,
                 _json_dumps({"source": "review"})),
            )
            sid = cursor.lastrowid
            _event(db, fb["conflict_id"], feedback_id, "signoff_agreed", reviewer, label,
                   {"signoff_id": sid})
            db.commit()
            row = db.execute("SELECT * FROM signoffs WHERE id=?", (sid,)).fetchone()
            env = _envelope_from_signoff(db, row, outcome="agreed", applied=True)
            _store_snapshot(db, sid, env)
            db.commit()
            return env

        # ---- 情形 3：标签冲突 ----
        # 3a. 带显式确认信号：把本次更正确认为新的有效人工意见
        if explicit_confirm:
            if conflict_row is None:
                conflict_row = _find_conflict_for_feedback(db, feedback_id, CONFLICT_OPEN)
            conflict_id = conflict_row["id"] if conflict_row else _create_conflict(
                db, feedback_id, fb["text"], cur_signoff_id, cur_label, now)
            cursor = db.execute(
                "INSERT INTO signoffs(signoff_no,receipt_no,request_id,fingerprint,feedback_id,text,"
                "reviewer,shift,label,base_label,base_version,kind,status,conflict_id,note,"
                "confidence_correction,created_at,confirmed_at,confirmed_by,response_snapshot,extra)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (signoff_no, receipt_no, request_id, fingerprint, feedback_id, fb["text"], reviewer,
                 shift, label, base_label, base_version, "correction", SIG_EFFECTIVE, conflict_id, note,
                 float(confidence) if confidence is not None else None, now, now, reviewer, None,
                 _json_dumps({"explicit_confirmation": True})),
            )
            sid = cursor.lastrowid
            if cur_signoff_id:
                db.execute("UPDATE signoffs SET status=? WHERE id=? AND status=?",
                           (SIG_SUPERSEDED, cur_signoff_id, SIG_EFFECTIVE))
            db.execute(
                "UPDATE feedback SET reviewed=?, effective_label=?, effective_signoff_id=?,"
                " version=?, conflict_id=?, confidence_correction=?, updated_at=? WHERE id=?",
                (label, label, sid, cur_version + 1, conflict_id,
                 float(confidence) if confidence is not None else fb["confidence_correction"], now, feedback_id),
            )
            db.execute(
                "UPDATE conflicts SET status=?, resolution=?, effective_signoff_id=?, effective_label=?,"
                " resolved_at=? WHERE id=?",
                (CONFLICT_CONFIRMED, "confirmed_correction", sid, label, now, conflict_id),
            )
            _event(db, conflict_id, feedback_id, "correction_confirmed_effective", reviewer, label,
                   {"signoff_id": sid, "previous_effective_signoff_id": cur_signoff_id,
                    "request_id": request_id, "receipt_no": receipt_no})
            _queue_upsert(
                db, kind="conflict", ref_id=conflict_id, feedback_id=feedback_id,
                title=f"反馈#{feedback_id} 标签冲突已确认更正为「{label}」",
                status="已裁决-更正生效", assignee=reviewer, signer=reviewer,
                reason=f"经办人 {reviewer} 显式确认更正；先前生效版本由 #{cur_signoff_id} 保留在版本链",
                pending_items=[{"item": "按新生效标签重算后续预测与评估", "owner": "模型值班"}],
            )
            db.commit()
            row = db.execute("SELECT * FROM signoffs WHERE id=?", (sid,)).fetchone()
            detail = _conflict_detail(db, conflict_id)
            env = _envelope_from_signoff(
                db, row, outcome="correction", applied=True, conflict=detail)
            _store_snapshot(db, sid, env)
            db.commit()
            return env

        # 3b. 普通旧页面提交：登记为冲突中的待确认建议，生效值保持不变
        if conflict_row is None:
            conflict_row = _find_conflict_for_feedback(db, feedback_id, CONFLICT_OPEN)
        if conflict_row is None:
            conflict_id = _create_conflict(db, feedback_id, fb["text"], cur_signoff_id, cur_label, now)
        else:
            conflict_id = conflict_row["id"]
        cursor = db.execute(
            "INSERT INTO signoffs(signoff_no,receipt_no,request_id,fingerprint,feedback_id,text,"
            "reviewer,shift,label,base_label,base_version,kind,status,conflict_id,note,"
            "confidence_correction,created_at,response_snapshot,extra)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (signoff_no, receipt_no, request_id, fingerprint, feedback_id, fb["text"], reviewer,
             shift, label, base_label, base_version, "signoff", SIG_CONFLICT, conflict_id, note,
             float(confidence) if confidence is not None else None, now, None,
             _json_dumps({"stale_submission": base_version is not None or base_label is not None})),
        )
        sid = cursor.lastrowid
        db.execute("UPDATE feedback SET conflict_id=?, updated_at=? WHERE id=?",
                  (conflict_id, now, feedback_id))
        _event(db, conflict_id, feedback_id, "conflict_detected", reviewer, label,
               {"challenger_signoff_id": sid, "effective_label": cur_label,
                "effective_signoff_id": cur_signoff_id, "base_label": base_label,
                "base_version": base_version, "request_id": request_id, "receipt_no": receipt_no})
        detail = _conflict_detail(db, conflict_id)
        _queue_upsert(
            db, kind="conflict", ref_id=conflict_id, feedback_id=feedback_id,
            title=f"反馈#{feedback_id} 签认冲突：「{cur_label}」(已生效) vs「{label}」(待确认)",
            status="待冲突核对", assignee=reviewer, signer=cur_label and (detail["effective"]["effective_reviewer"] or "先前经办人"),
            reason=(f"后到页面（{reviewer} 提交「{label}」）与已生效签认"
                   f"（{detail['effective']['effective_reviewer'] or '先前经办人'}·「{cur_label}」）冲突；"
                   "未获显式确认前不覆盖生效值、不进入训练输入"),
            pending_items=[
                {"item": "核对请求与回执，确认是否维持原生效标签", "owner": detail["effective"]["effective_reviewer"] or "先前经办人"},
                {"item": "若采纳新意见，需显式确认更正", "owner": reviewer},
                {"item": "校准核销：按本轮名额判定入样并给出补核条件", "owner": "校准值班"},
            ],
        )
        db.commit()
        row = db.execute("SELECT * FROM signoffs WHERE id=?", (sid,)).fetchone()
        env = _envelope_from_signoff(
            db, row, outcome="conflict", applied=False, conflict=detail,
            message=(f"检测到与已生效签认「{cur_label}」冲突：本次「{label}」已登记为待确认建议"
                     f"（回执 {receipt_no}），线上生效标签仍为「{cur_label}」；请在冲突页核对后显式确认"),
        )
        _store_snapshot(db, sid, env)
        db.commit()
        return env
    except HTTPException:
        try:
            db.rollback()
        except sqlite3.Error:
            pass
        raise
    finally:
        db.close()


def _create_conflict(db: sqlite3.Connection, feedback_id: int, text: str,
                     effective_signoff_id: int | None, effective_label: str | None,
                     now: str, participant_ids: list[int] | None = None) -> int:
    seq = _seq(db, "conflicts")
    conflict_no = f"CF-{_today()}-{seq:04d}"
    participants = list(participant_ids or [])
    if effective_signoff_id and effective_signoff_id not in participants:
        participants.append(effective_signoff_id)
    cursor = db.execute(
        "INSERT INTO conflicts(conflict_no,feedback_id,text,status,rule,resolution,"
        "effective_signoff_id,effective_label,created_at,detail)"
        " VALUES(?,?,?,?,?,?,?,?,?,?)",
        (conflict_no, feedback_id, text, CONFLICT_OPEN,
         TRAINING_RULES["conflict"]["precedence"], None,
         effective_signoff_id, effective_label, now,
         _json_dumps({"rule_version": TRAINING_RULES["policy_version"],
                      "participant_signoff_ids": participants})),
    )
    return cursor.lastrowid


def _conflict_signoff_rows(db: sqlite3.Connection, conflict: sqlite3.Row) -> list[sqlite3.Row]:
    """汇总冲突的全部真实签认：conflict_id 直接关联 + 建单时登记的参与方。

    首个生效签认产生时还没有冲突单，其 ``conflict_id`` 为空；通过 conflict.detail
    里的 participant_signoff_ids 把它纳入同一份冲突，保证“两份真实签认”都可核对、
    可核销。确认更正后 conflicts.effective_signoff_id 会移动，因此不能只靠该指针。
    """
    ids: set[int] = set()
    detail = _json_loads(conflict["detail"], {}) or {}
    for pid in detail.get("participant_signoff_ids") or []:
        pid_int = _as_int(pid)
        if pid_int is not None:
            ids.add(pid_int)
    if conflict["effective_signoff_id"]:
        ids.add(int(conflict["effective_signoff_id"]))
    for r in db.execute("SELECT id FROM signoffs WHERE conflict_id=?", (conflict["id"],)).fetchall():
        ids.add(int(r["id"]))
    rows = [db.execute("SELECT * FROM signoffs WHERE id=?", (sid,)).fetchone() for sid in ids]
    return [r for r in rows if r is not None]


def _conflict_entries(db: sqlite3.Connection, conflict_id: int) -> list[dict[str, Any]]:
    c = db.execute("SELECT * FROM conflicts WHERE id=?", (conflict_id,)).fetchone()
    if not c:
        return []
    return [_signoff_view(r) for r in sorted(_conflict_signoff_rows(db, c), key=lambda r: r["id"])]


def _store_snapshot(db: sqlite3.Connection, signoff_id: int, env: dict[str, Any]) -> None:
    db.execute("UPDATE signoffs SET response_snapshot=? WHERE id=?",
               (_json_dumps(env), signoff_id))


def _envelope_from_signoff(db: sqlite3.Connection, row: sqlite3.Row, *, outcome: str,
                           applied: bool, conflict: dict[str, Any] | None = None,
                           message: str | None = None, replayed: bool = False) -> dict[str, Any]:
    sv = _signoff_view(row)
    fb = db.execute("SELECT * FROM feedback WHERE id=?", (row["feedback_id"],)).fetchone()
    effective = _effective_snapshot(db, row["feedback_id"])
    if conflict is None and row["conflict_id"]:
        conflict = _conflict_detail(db, row["conflict_id"])
    default_msg = {
        "effective": f"签认「{row['label']}」已生效并进入后续训练输入",
        "agreed": f"签认「{row['label']}」与已生效意见一致，已留痕",
        "conflict": "签认冲突已登记，等待冲突核对",
        "correction": f"更正「{row['label']}」已经显式确认并成为新的生效意见",
    }.get(outcome, "签认已处理")
    return {
        "ok": True,
        "success": applied,
        "handled": True,
        "message": message or default_msg,
        "outcome": outcome,
        "verdict": outcome,
        "applied": applied,
        "accepted": applied,
        "conflict_detected": outcome == "conflict" or conflict is not None and conflict.get("status") == CONFLICT_OPEN,
        "idempotent_replay": replayed,
        "replayed": replayed,
        "request_id": row["request_id"],
        "receipt_no": row["receipt_no"],
        "signoff_no": row["signoff_no"],
        "signoff": sv,
        "receipt": sv["receipt"],
        "conflict": conflict,
        "conflict_id": row["conflict_id"],
        "effective": effective,
        # 旧版 review 契约兼容字段：reviewed 始终是裁决后的真实生效标签
        "id": row["feedback_id"],
        "reviewed": (effective or {}).get("reviewed") if outcome == "conflict" else row["label"] if applied else (effective or {}).get("reviewed"),
        "effective_label": (effective or {}).get("effective_label"),
        "submitted_label": row["label"],
        "requested_label": row["label"],
        "original_suggested": fb["suggested"] if fb else None,
        "original_score": fb["score"] if fb else None,
        "corrected": bool(fb and fb["suggested"] != row["label"]),
    }


# --------------------------------------------------------------------------- #
# 冲突核对查询 / 显式确认
# --------------------------------------------------------------------------- #
def list_conflicts(status: str | None = None, feedback_id: int | None = None) -> dict[str, Any]:
    db = connect()
    try:
        sql = "SELECT id FROM conflicts WHERE 1=1"
        args: list[Any] = []
        if status:
            sql += " AND status=?"
            args.append(status)
        if feedback_id is not None:
            sql += " AND feedback_id=?"
            args.append(feedback_id)
        sql += " ORDER BY id DESC LIMIT 200"
        ids = [r["id"] for r in db.execute(sql, args).fetchall()]
        items = [_conflict_detail(db, cid) for cid in ids]
        counts = {
            CONFLICT_OPEN: db.execute("SELECT COUNT(*) c FROM conflicts WHERE status=?", (CONFLICT_OPEN,)).fetchone()["c"],
            CONFLICT_CONFIRMED: db.execute("SELECT COUNT(*) c FROM conflicts WHERE status=?", (CONFLICT_CONFIRMED,)).fetchone()["c"],
            CONFLICT_UPHELD: db.execute("SELECT COUNT(*) c FROM conflicts WHERE status=?", (CONFLICT_UPHELD,)).fetchone()["c"],
        }
        return {"items": items, "total": len(items), "counts": counts}
    finally:
        db.close()


def check_feedback_conflict(feedback_id: int, base_version: int | None = None,
                            base_label: str | None = None) -> dict[str, Any]:
    db = connect()
    try:
        fb = db.execute("SELECT * FROM feedback WHERE id=?", (feedback_id,)).fetchone()
        if not fb:
            raise ConflictError(404, "反馈不存在")
        # 核对接口返回最近一笔冲突（含已裁决），并单独标出是否仍有待核对的开放单
        conflict_row = _find_conflict_for_feedback(db, feedback_id, None)
        open_row = _find_conflict_for_feedback(db, feedback_id, CONFLICT_OPEN)
        conflict = _conflict_detail(db, conflict_row["id"]) if conflict_row else None
        open_conflict = _conflict_detail(db, open_row["id"]) if open_row else None
        cur_version = fb["version"] or 0
        cur_label = fb["reviewed"]
        stale: bool | None = None
        reasons: list[str] = []
        if base_version is not None and base_version < cur_version:
            stale = True
            reasons.append(f"页面版本 v{base_version} 早于当前生效版本 v{cur_version}")
        if base_label is not None and cur_label is not None and base_label != cur_label:
            stale = True
            reasons.append(f"页面显示标签「{base_label}」与当前生效标签「{cur_label}」不一致")
        if base_label is None and cur_label is not None and base_version in (None, 0):
            # 旧卡打开时还没有签认：晚班/旧窗口看到的是“没有签认”的状态
            if base_version == 0 or base_version is None:
                stale = True
                reasons.append("页面加载时该反馈尚无签认，期间已发生新的签认")
        return {
            "feedback_id": feedback_id,
            "id": feedback_id,
            "text": fb["text"],
            "current": {
                "label": cur_label,
                "effective_label": fb["effective_label"] or cur_label,
                "version": cur_version,
                "effective_signoff_id": fb["effective_signoff_id"],
                "effective_reviewer": (db.execute(
                    "SELECT reviewer FROM signoffs WHERE id=?", (fb["effective_signoff_id"],)
                ).fetchone()["reviewer"] if fb["effective_signoff_id"] else None),
            },
            "view": {"base_label": base_label, "base_version": base_version},
            "is_stale": stale,
            "stale": stale,
            "stale_reasons": reasons,
            "conflict": conflict,
            "conflict_id": conflict["id"] if conflict else None,
            "open_conflict": open_conflict,
            "open_conflict_id": open_conflict["id"] if open_conflict else None,
            "can_confirm": bool(open_conflict),
            "message": (
                f"该笔当前生效标签为「{cur_label}」（v{cur_version}）"
                + (f"；存在待核对冲突 #{open_conflict['conflict_no']}" if open_conflict else
                   (f"；最近冲突 #{conflict['conflict_no']} 已裁决为 {conflict['status']}" if conflict else ""))
            ),
        }
    finally:
        db.close()


def confirm_conflict(conflict_id_or_no: str, payload: dict[str, Any]) -> dict[str, Any]:
    choice = str(_pick(payload, ["choice", "decision", "resolution", "action", "选择", "裁决"], "")).strip().lower()
    reviewer = str(_pick(payload, ["reviewer", "operator", "signer", "confirmed_by", "经办人", "确认人", "签字人"], "冲突核对员")).strip()
    note = _pick(payload, ["note", "remark", "备注"])
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        c = db.execute("SELECT * FROM conflicts WHERE id=? OR conflict_no=?",
                       (_as_int(conflict_id_or_no) or -1, str(conflict_id_or_no))).fetchone()
        if not c:
            db.rollback()
            raise ConflictError(404, "冲突核对单不存在")
        cid = c["id"]
        if c["status"] != CONFLICT_OPEN:
            detail = _conflict_detail(db, cid)
            db.commit()
            return {"ok": True, "idempotent_replay": True, "message": f"冲突 {c['conflict_no']} 已裁决为 {c['status']}",
                    "outcome": c["status"], "conflict": detail, "effective": detail["effective"]}

        entries = _conflict_signoff_rows(db, c)
        challengers = [e for e in entries if e["status"] == SIG_CONFLICT]
        effective_id = c["effective_signoff_id"]

        choose_new = choice in {"new", "correction", "proposal", "later", "challenger", "confirm_correction",
                                "采纳新意见", "采纳更正", "确认更正", "新标签", "后到意见"}
        explicit_signoff = _as_int(_pick(payload, ["signoff_id", "signoffId", "claim_id"]))

        if explicit_signoff is not None:
            target = next((e for e in entries if e["id"] == explicit_signoff), None)
            if target is None:
                db.rollback()
                raise ConflictError(404, "该冲突下不存在指定签认")
            choose_new = target["id"] != effective_id

        now = _now()
        fb = db.execute("SELECT * FROM feedback WHERE id=?", (c["feedback_id"],)).fetchone()
        cur_version = fb["version"] or 0

        if choose_new and challengers:
            target = None
            if explicit_signoff is not None:
                target = next(e for e in challengers if e["id"] == explicit_signoff)
            if target is None:
                target = challengers[-1]  # 最近一条待确认建议
            sid = target["id"]
            new_label = target["label"]
            db.execute("UPDATE signoffs SET status=?, confirmed_at=?, confirmed_by=? WHERE id=?",
                       (SIG_EFFECTIVE, now, reviewer, sid))
            if effective_id:
                db.execute("UPDATE signoffs SET status=? WHERE id=? AND status=?",
                           (SIG_SUPERSEDED, effective_id, SIG_EFFECTIVE))
            db.execute(
                "UPDATE feedback SET reviewed=?, effective_label=?, effective_signoff_id=?,"
                " version=?, conflict_id=?, updated_at=? WHERE id=?",
                (new_label, new_label, sid, cur_version + 1, cid, now, c["feedback_id"]),
            )
            db.execute("UPDATE conflicts SET status=?, resolution=?, effective_signoff_id=?,"
                       " effective_label=?, resolved_at=? WHERE id=?",
                       (CONFLICT_CONFIRMED, "confirmed_correction", sid, new_label, now, cid))
            _event(db, cid, c["feedback_id"], "conflict_confirmed_new", reviewer, new_label,
                   {"adopted_signoff_id": sid, "adopted_reviewer": target["reviewer"],
                    "note": note, "previous_effective_signoff_id": effective_id})
            _queue_upsert(
                db, kind="conflict", ref_id=cid, feedback_id=c["feedback_id"],
                title=f"反馈#{c['feedback_id']} 冲突已确认：生效标签改为「{new_label}」",
                status="已裁决-更正生效", assignee=target["reviewer"], signer=target["reviewer"],
                reason=f"由 {reviewer} 显式确认采纳 {target['reviewer']} 的更正；新有效意见签字人={target['reviewer']}",
                pending_items=[{"item": "后续预测与候选评估按新生效标签执行", "owner": "模型值班"}],
            )
            outcome = "confirmed_correction"
            message = f"更正「{new_label}」已显式确认并成为新的有效人工意见（签字人：{target['reviewer']}）"
        else:
            # 维持先前生效版本；未获采纳的建议标记为 upheld，保留全部痕迹
            db.execute("UPDATE conflicts SET status=?, resolution=?, resolved_at=? WHERE id=?",
                       (CONFLICT_UPHELD, "earlier_effective", now, cid))
            for e in challengers:
                db.execute("UPDATE signoffs SET status=? WHERE id=?", (SIG_UPHELD, e["id"]))
            _event(db, cid, c["feedback_id"], "conflict_upheld_earlier", reviewer, c["effective_label"],
                   {"kept_signoff_id": effective_id, "note": note})
            eff_reviewer = None
            if effective_id:
                er = db.execute("SELECT reviewer FROM signoffs WHERE id=?", (effective_id,)).fetchone()
                eff_reviewer = er["reviewer"] if er else None
            _queue_upsert(
                db, kind="conflict", ref_id=cid, feedback_id=c["feedback_id"],
                title=f"反馈#{c['feedback_id']} 冲突核对完成：维持「{c['effective_label']}」",
                status="已裁决-维持原生效", assignee=eff_reviewer, signer=eff_reviewer,
                reason=f"核对后维持先前经办人（{eff_reviewer}）的生效意见；后到建议未获确认",
                pending_items=[{"item": "未采纳建议可发起补核或下一轮校准", "owner": "校准值班"}],
            )
            outcome = "upheld"
            message = f"已维持当前生效标签「{c['effective_label']}」（先前经办人职责保留）"

        db.commit()
        detail = _conflict_detail(db, cid)
        return {"ok": True, "message": message, "outcome": outcome, "status": c["status"] and detail["status"],
                "conflict": detail, "effective": detail["effective"]}
    except HTTPException:
        try:
            db.rollback()
        except sqlite3.Error:
            pass
        raise
    finally:
        db.close()


def get_request_receipt(key: str) -> dict[str, Any]:
    db = connect()
    try:
        row = _find_signoff(db, key)
        if not row:
            raise ConflictError(404, "未找到对应的请求或回执")
        sv = _signoff_view(row)
        conflict = _conflict_detail(db, row["conflict_id"]) if row["conflict_id"] else None
        snapshot = _json_loads(row["response_snapshot"], None)
        return {
            "ok": True,
            "request": sv,
            "receipt": sv["receipt"],
            "signoff": sv,
            "conflict": conflict,
            "adjudication": snapshot,
            "message": "可凭请求号/回执号核对该笔签认的请求、回执与裁决",
        }
    finally:
        db.close()


def list_signoffs(feedback_id: int | None = None, conflict_id: int | None = None,
                 reviewer: str | None = None) -> dict[str, Any]:
    db = connect()
    try:
        sql = "SELECT * FROM signoffs WHERE 1=1"
        args: list[Any] = []
        if feedback_id is not None:
            sql += " AND feedback_id=?"
            args.append(feedback_id)
        if conflict_id is not None:
            sql += " AND conflict_id=?"
            args.append(conflict_id)
        if reviewer:
            sql += " AND reviewer=?"
            args.append(reviewer)
        sql += " ORDER BY id DESC LIMIT 500"
        rows = db.execute(sql, args).fetchall()
        items = [_signoff_view(r) for r in rows]
        return {"items": items, "total": len(items)}
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# 待复核清单 / 工作台一致性
# --------------------------------------------------------------------------- #
def list_pending(kind: str = "all") -> dict[str, Any]:
    db = connect()
    try:
        conflicts = [
            _conflict_detail(db, r["id"])
            for r in db.execute(
                "SELECT id FROM conflicts WHERE status=? ORDER BY id DESC", (CONFLICT_OPEN,)
            ).fetchall()
        ]
        rechecks = []
        for r in db.execute(
            "SELECT ce.*, cr.round_no FROM calibration_entries ce"
            " JOIN calibration_rounds cr ON cr.id=ce.round_id"
            " WHERE ce.recheck_result='待补核' ORDER BY ce.id DESC"
        ).fetchall():
            rechecks.append({
                "id": r["id"], "kind": "recheck", "queue_no": f"RC-{r['id']:04d}",
                "round_id": r["round_id"], "round_no": r["round_no"],
                "signoff_id": r["signoff_id"], "feedback_id": r["feedback_id"],
                "reviewer": r["reviewer"], "label": r["label"],
                "condition": r["recheck_condition"], "result": r["recheck_result"],
                "status": r["recheck_status"],
                "pending_items": [{"item": r["recheck_condition"], "owner": r["reviewer"]}],
            })
        evaluations = [_evaluation_view(db, r) for r in db.execute(
            "SELECT * FROM evaluations WHERE status IN ('sampled','running','paused')"
            " OR disposition IS NULL ORDER BY id DESC").fetchall()]
        queue_rows = [dict(r) for r in db.execute(
            "SELECT * FROM queue_items WHERE status NOT LIKE '已裁决%' ORDER BY id DESC LIMIT 200"
        ).fetchall()]
        items: list[dict[str, Any]] = []
        if kind in ("all", "conflict"):
            for c in conflicts:
                items.append({
                    "queue_no": f"Q-CF-{c['id']:04d}", "kind": "conflict", "ref_id": c["id"],
                    "feedback_id": c["feedback_id"], "title": f"签认冲突待核对 #{c['conflict_no']}",
                    "status": "待冲突核对", "assignee": c["effective"]["effective_reviewer"] if c["effective"] else None,
                    "conflict": c, "pending_items": [
                        {"item": "核对请求与回执并裁决冲突", "owner": "冲突核对员"},
                    ],
                })
        if kind in ("all", "recheck"):
            items.extend(rechecks)
        if kind in ("all", "evaluation"):
            for e in evaluations:
                items.append({
                    "queue_no": e["eval_no"], "kind": "evaluation", "ref_id": e["id"],
                    "feedback_id": e["feedback_id"], "title": f"候选评估 {e['eval_no']} 待确认/处置",
                    "status": e["status"], "assignee": e["evaluator"], "signer": e.get("signer"),
                    "evaluation": e, "pending_items": e.get("pending_rechecks") or [],
                })
        counts = {"conflict": len(conflicts), "recheck": len(rechecks), "evaluation": len(evaluations),
                  "queue_rows": len(queue_rows)}
        return {"items": items, "total": len(items), "counts": counts,
                "conflicts": conflicts, "rechecks": rechecks, "evaluations": evaluations,
                "queue": queue_rows, "synced": True}
    finally:
        db.close()


def workbench_snapshot() -> dict[str, Any]:
    db = connect()
    try:
        rows = db.execute("SELECT * FROM feedback ORDER BY id DESC LIMIT 50").fetchall()
        items = []
        mismatch = 0
        for r in rows:
            d = dict(r)
            eff = d.get("effective_label") or d.get("reviewed")
            if d.get("reviewed") is not None and eff != d["reviewed"]:
                mismatch += 1
            conflict = None
            if d.get("conflict_id"):
                cr = db.execute("SELECT id, conflict_no, status FROM conflicts WHERE id=?",
                                (d["conflict_id"],)).fetchone()
                if cr:
                    conflict = dict(cr)
            items.append({
                "id": d["id"], "text": d["text"], "suggested": d["suggested"], "score": d["score"],
                "reviewed": d["reviewed"], "effective_label": eff, "version": d["version"] or 0,
                "effective_signoff_id": d["effective_signoff_id"],
                "conflict_id": d["conflict_id"], "conflict": conflict,
                "label_source": "effective_human_signoff" if d["reviewed"] else "model_suggestion",
            })
        open_conflicts = db.execute("SELECT COUNT(*) c FROM conflicts WHERE status=?", (CONFLICT_OPEN,)).fetchone()["c"]
        total_conflicts = db.execute("SELECT COUNT(*) c FROM conflicts").fetchone()["c"]
        pending = db.execute("SELECT COUNT(*) c FROM queue_items WHERE status NOT LIKE '已裁决%'").fetchone()["c"]
        return {
            "items": items, "total": len(items),
            "consistent": mismatch == 0,
            "label_consistency": "workbench 与 recent 均以 feedback.reviewed（实际生效标签）为唯一口径",
            "conflicts": {"open": open_conflicts, "total": total_conflicts},
            "pending_count": pending,
            "model_version": "sentiment-v1.0",
            "rules": TRAINING_RULES,
        }
    finally:
        db.close()


def enrich_recent_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """给 /api/triage/recent 的条目补上生效版本与冲突状态（失败不影响主接口）。"""
    try:
        db = connect()
        try:
            for item in items:
                fid = item.get("id")
                row = db.execute("SELECT version, effective_label, effective_signoff_id, conflict_id"
                                 " FROM feedback WHERE id=?", (fid,)).fetchone()
                if row:
                    item["effective_label"] = row["effective_label"] or item.get("reviewed")
                    item["version"] = row["version"] or 0
                    item["effective_signoff_id"] = row["effective_signoff_id"]
                    item["conflict_id"] = row["conflict_id"]
                    if row["conflict_id"]:
                        cr = db.execute("SELECT conflict_no, status FROM conflicts WHERE id=?",
                                        (row["conflict_id"],)).fetchone()
                        if cr:
                            item["conflict_status"] = cr["status"]
                            item["conflict_no"] = cr["conflict_no"]
        finally:
            db.close()
    except Exception:  # noqa: BLE001 - 增强字段是附加能力，不能拖垮列表
        pass
    return items


# --------------------------------------------------------------------------- #
# 训练规则与实际入样证据
# --------------------------------------------------------------------------- #
def training_rules() -> dict[str, Any]:
    return {"ok": True, **TRAINING_RULES}


def training_samples() -> dict[str, Any]:
    db = connect()
    try:
        evidence = []
        by_label = {label: 0 for label in LABELS}
        rows = db.execute(
            "SELECT f.id AS feedback_id, f.text, f.reviewed, f.effective_signoff_id,"
            " s.reviewer, s.signoff_no, s.conflict_id FROM feedback f"
            " LEFT JOIN signoffs s ON s.id=f.effective_signoff_id"
            " WHERE f.reviewed IS NOT NULL ORDER BY f.id"
        ).fetchall()
        for r in rows:
            label = r["reviewed"]
            if label in by_label:
                by_label[label] += 1
            evidence.append({
                "evidence_id": f"EV-{r['feedback_id']:05d}",
                "source": "effective_human_signoff",
                "feedback_id": r["feedback_id"],
                "text": r["text"],
                "label": label,
                "reviewer": r["reviewer"],
                "signoff_no": r["signoff_no"],
                "conflict_id": r["conflict_id"],
                "in_training_corpus": True,
                "admitted": True,
            })
        excluded = [
            {"signoff_id": r["id"], "signoff_no": r["signoff_no"], "feedback_id": r["feedback_id"],
             "reviewer": r["reviewer"], "label": r["label"], "status": r["status"]}
            for r in db.execute(
                "SELECT id, signoff_no, feedback_id, reviewer, label, status FROM signoffs"
                " WHERE status IN (?, ?) ORDER BY id", (SIG_CONFLICT, SIG_UPHELD)
            ).fetchall()
        ]
        return {
            "ok": True,
            "scope_rule": TRAINING_RULES["training_input"]["rule"],
            "labels": LABELS,
            "seed_samples": sum(len(v) for v in __import__("app.triage_feature", fromlist=["SAMPLES"]).SAMPLES.values()),
            "human_evidence_count": len(evidence),
            "by_label": by_label,
            "evidence": evidence,
            "excluded_unconfirmed": excluded,
            "excluded_count": len(excluded),
        }
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# 校准名额与核销
# --------------------------------------------------------------------------- #
def create_round(payload: dict[str, Any]) -> dict[str, Any]:
    quota = _as_int(_pick(payload, ["quota", "quota_limit", "名额", "校准名额上限"]))
    if quota is None:
        quota = int(TRAINING_RULES["calibration"]["default_quota"])
    if quota < 0:
        raise ConflictError(422, "校准名额不能为负数")
    note = _pick(payload, ["note", "remark", "名称"])
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        seq = _seq(db, "calibration_rounds")
        round_no = f"CAL-{_today()}-{seq:04d}"
        cur = db.execute(
            "INSERT INTO calibration_rounds(round_no,quota,status,rule_json,note,created_at)"
            " VALUES(?,?,?,?,?,?)",
            (round_no, quota, "open", _json_dumps(TRAINING_RULES["calibration"]), note, _now()),
        )
        rid = cur.lastrowid
        db.commit()
        return {"ok": True, "round": _round_view(db, rid)}
    except HTTPException:
        db.rollback()
        raise
    finally:
        db.close()


def _round_view(db: sqlite3.Connection, rid: int) -> dict[str, Any]:
    r = db.execute("SELECT * FROM calibration_rounds WHERE id=?", (rid,)).fetchone()
    if not r:
        raise ConflictError(404, "校准轮次不存在")
    entries = [dict(e) for e in db.execute(
        "SELECT * FROM calibration_entries WHERE round_id=? ORDER BY quota_rank, id", (rid,)
    ).fetchall()]
    return {
        "id": r["id"], "round_id": r["id"], "round_no": r["round_no"],
        "quota": r["quota"], "quota_limit": r["quota"], "status": r["status"],
        "admitted_count": r["admitted_count"], "note": r["note"],
        "created_at": r["created_at"], "settled_at": r["settled_at"],
        "entries": entries,
    }


def list_rounds() -> dict[str, Any]:
    db = connect()
    try:
        ids = [r["id"] for r in db.execute("SELECT id FROM calibration_rounds ORDER BY id DESC LIMIT 100").fetchall()]
        return {"items": [_round_view(db, i) for i in ids], "total": len(ids)}
    finally:
        db.close()


def write_off(round_id: int | str | None, payload: dict[str, Any]) -> dict[str, Any]:
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        if round_id is None:
            rid_in = _as_int(_pick(payload, ["round_id", "roundId", "round_no"]))
            if rid_in is not None:
                round_row = db.execute("SELECT * FROM calibration_rounds WHERE id=? OR round_no=?",
                                      (rid_in, str(_pick(payload, ["round_no"], "")))).fetchone()
            else:
                round_row = db.execute("SELECT * FROM calibration_rounds WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
                if round_row is None:
                    seq = _seq(db, "calibration_rounds")
                    rn = f"CAL-{_today()}-{seq:04d}"
                    cur = db.execute(
                        "INSERT INTO calibration_rounds(round_no,quota,status,rule_json,note,created_at)"
                        " VALUES(?,?,?,?,?,?)",
                        (rn, int(_pick(payload, ["quota"], TRAINING_RULES["calibration"]["default_quota"])),
                         "open", _json_dumps(TRAINING_RULES["calibration"]), "核销时自动建轮", _now()))
                    round_row = db.execute("SELECT * FROM calibration_rounds WHERE id=?", (cur.lastrowid,)).fetchone()
        else:
            round_row = db.execute("SELECT * FROM calibration_rounds WHERE id=? OR round_no=?",
                                   (_as_int(round_id) or -1, str(round_id))).fetchone()
        if not round_row:
            db.rollback()
            raise ConflictError(404, "校准轮次不存在")
        rid = round_row["id"]
        quota = int(round_row["quota"])

        # 收集本轮要核销的真实签认
        signoff_rows: list[sqlite3.Row] = []
        signoff_ids = _pick(payload, ["signoff_ids", "signoffIds", "签认编号"])
        conflict_ref = _pick(payload, ["conflict_id", "conflictId", "conflict_no"])
        feedback_id = _as_int(_pick(payload, ["feedback_id", "item_id"]))
        if isinstance(signoff_ids, list) and signoff_ids:
            for sid in signoff_ids:
                row = db.execute("SELECT * FROM signoffs WHERE id=?", (_as_int(sid),)).fetchone()
                if row:
                    signoff_rows.append(row)
        elif conflict_ref is not None:
            c = db.execute("SELECT * FROM conflicts WHERE id=? OR conflict_no=?",
                           (_as_int(conflict_ref) or -1, str(conflict_ref))).fetchone()
            if not c:
                db.rollback()
                raise ConflictError(404, "冲突核对单不存在")
            signoff_rows = _conflict_signoff_rows(db, c)
            feedback_id = c["feedback_id"]
            db.execute("UPDATE conflicts SET quota_round_id=? WHERE id=?", (rid, c["id"]))
        elif feedback_id is not None:
            c = _find_conflict_for_feedback(db, feedback_id, None)
            if c:
                signoff_rows = _conflict_signoff_rows(db, c)
                db.execute("UPDATE conflicts SET quota_round_id=? WHERE id=?", (rid, c["id"]))
            else:
                signoff_rows = db.execute(
                    "SELECT * FROM signoffs WHERE feedback_id=? AND status IN (?,?,?) ORDER BY id",
                    (feedback_id, SIG_EFFECTIVE, SIG_AGREED, SIG_CONFLICT)).fetchall()
        else:
            # 默认核销所有尚未进入本轮的冲突签认
            signoff_rows = db.execute(
                "SELECT s.* FROM signoffs s LEFT JOIN calibration_entries ce"
                " ON ce.signoff_id=s.id AND ce.round_id=?"
                " WHERE ce.id IS NULL AND s.conflict_id IS NOT NULL ORDER BY s.id", (rid,)).fetchall()

        if not signoff_rows:
            db.rollback()
            raise ConflictError(422, "没有可核销的真实签认（需要指定 conflict_id / feedback_id / signoff_ids）")

        # 核销优先级：当前生效版本优先，其次签认先后（id 升序）
        signoff_rows = sorted(
            signoff_rows,
            key=lambda s: (0 if s["status"] == SIG_EFFECTIVE else 1, int(s["id"])),
        )

        already = db.execute("SELECT COUNT(*) c FROM calibration_entries WHERE round_id=? AND admitted=1",
                             (rid,)).fetchone()["c"]
        remaining_slots = quota - already
        results = []
        rank = already
        for s in signoff_rows:
            existing_entry = db.execute("SELECT * FROM calibration_entries WHERE round_id=? AND signoff_id=?",
                                        (rid, s["id"])).fetchone()
            if existing_entry:
                results.append(_entry_view(existing_entry, s))
                continue
            fb = db.execute("SELECT reviewed, version FROM feedback WHERE id=?", (s["feedback_id"],)).fetchone()
            is_effective = 1 if s["status"] == SIG_EFFECTIVE or (fb and fb["reviewed"] == s["label"] and s["status"] != SIG_CONFLICT) else 0
            evidence_in_scope = 1 if fb and fb["reviewed"] == s["label"] and s["status"] in (SIG_EFFECTIVE, SIG_CONFIRMED) else 0
            # 排序优先级由调用顺序（生效版本在前）保证；这里按规则再校正一次
            can_take_slot = remaining_slots > 0
            if can_take_slot and evidence_in_scope:
                rank += 1
                decision = "admitted"
                admitted = 1
                remaining_slots -= 1
                condition = "该签认为实际生效版本且其文本-标签证据已在训练入样范围内，按本轮校准名额核销入样"
                result = "无需补核"
                recheck_status = "passed"
            elif not evidence_in_scope:
                decision = "deferred_recheck"
                admitted = 0
                if s["status"] == SIG_CONFLICT:
                    condition = (f"该签认（{s['reviewer']}·「{s['label']}」）与当前生效标签"
                                 f"（{fb['reviewed'] if fb else '?'}）冲突且尚未获明确确认；"
                                 "需先在冲突页核对并显式确认更正，或由第三名复核人补核一致后，方可进入下一轮校准")
                else:
                    condition = "该签认对应的版本已被明确更正取代，需补核历史样本的处置后再决定是否入样"
                result = "待补核"
                recheck_status = "pending"
            else:
                decision = "quota_exhausted"
                admitted = 0
                condition = (f"本轮校准名额上限为 {quota}，名额已用完；该笔（{s['reviewer']}·「{s['label']}」）"
                             "本轮不能接受，转入下一轮名额或安排补核")
                result = "待补核"
                recheck_status = "pending"
            cur = db.execute(
                "INSERT INTO calibration_entries(round_id,signoff_id,conflict_id,feedback_id,reviewer,label,"
                "is_effective,evidence_in_scope,decision,admitted,quota_rank,recheck_condition,recheck_result,"
                "recheck_status,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (rid, s["id"], s["conflict_id"], s["feedback_id"], s["reviewer"], s["label"],
                 is_effective, evidence_in_scope, decision, admitted,
                 rank if admitted else None, condition, result, recheck_status, _now()),
            )
            entry = db.execute("SELECT * FROM calibration_entries WHERE id=?", (cur.lastrowid,)).fetchone()
            results.append(_entry_view(entry, s))

        admitted_total = db.execute("SELECT COUNT(*) c FROM calibration_entries WHERE round_id=? AND admitted=1",
                                    (rid,)).fetchone()["c"]
        db.execute("UPDATE calibration_rounds SET status='written_off', admitted_count=?, settled_at=? WHERE id=?",
                   (admitted_total, _now(), rid))
        if conflict_ref is not None or feedback_id is not None:
            cid = None
            if conflict_ref is not None:
                c = db.execute("SELECT id FROM conflicts WHERE id=? OR conflict_no=?",
                               (_as_int(conflict_ref) or -1, str(conflict_ref))).fetchone()
                cid = c["id"] if c else None
            elif feedback_id is not None:
                c = _find_conflict_for_feedback(db, feedback_id, None)
                cid = c["id"] if c else None
            if cid:
                _event(db, cid, feedback_id or 0, "calibration_write_off", "校准值班", None,
                       {"round_no": round_row["round_no"], "quota": quota, "admitted": admitted_total,
                        "entries": [{"signoff_id": e["signoff_id"], "label": e["label"],
                                    "admitted": e["admitted"], "recheck_result": e["recheck_result"]} for e in results]})
                for e in results:
                    _queue_upsert(
                        db, kind="recheck", ref_id=e["id"], feedback_id=e["feedback_id"],
                        title=f"校准核销补核：{e['reviewer']}·「{e['label']}」",
                        status=e["recheck_result"], assignee=e["reviewer"], signer=e["reviewer"],
                        reason=e["recheck_condition"],
                        pending_items=[{"item": e["recheck_condition"], "owner": e["reviewer"]}],
                    )
        db.commit()
        view = _round_view(db, rid)
        return {
            "ok": True,
            "message": f"核销完成：本轮名额上限 {quota}，接受 {admitted_total} 笔，其余签认已分别给出补核条件",
            "round": view,
            "round_no": view["round_no"],
            "quota": quota,
            "quota_limit": quota,
            "admitted_count": admitted_total,
            "remaining_slots": max(0, quota - admitted_total),
            "entries": results,
            "results": results,
            # 中文键便于直接断言
            "核销结果": [
                {
                    "经办人": e["reviewer"], "签字人": e["signer"], "标签": e["label"],
                    "是否入样": bool(e["admitted"]), "接受": bool(e["admitted"]),
                    "补核条件": e["recheck_condition"], "补核结果": e["recheck_result"],
                }
                for e in results
            ],
        }
    except HTTPException:
        try:
            db.rollback()
        except sqlite3.Error:
            pass
        raise
    finally:
        db.close()


def _entry_view(entry: sqlite3.Row, signoff: sqlite3.Row | None = None) -> dict[str, Any]:
    d = dict(entry)
    for flag in ("admitted", "is_effective", "evidence_in_scope"):
        if flag in d:
            d[flag] = bool(d[flag])
    d["signer"] = d.get("reviewer")
    d["accepted"] = bool(d["admitted"])
    d["in_sample_evidence"] = bool(d["evidence_in_scope"])
    d["recheck"] = {
        "condition": d["recheck_condition"],
        "result": d["recheck_result"],
        "status": d["recheck_status"],
        "required": [] if d["admitted"] else ["冲突显式确认或第三人补核", "下一轮校准名额"],
    }
    return d


# --------------------------------------------------------------------------- #
# 候选评估：取样、暂停/恢复、两种处置、回调围栏
# --------------------------------------------------------------------------- #
def _evaluation_view(db: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    d = dict(row)
    d["pending_rechecks"] = _json_loads(row["pending_rechecks"], []) or []
    d["correction"] = _json_loads(row["correction_json"], None)
    d["resume_context"] = _json_loads(row["resume_context"], None)
    d["last_callback"] = _json_loads(row["last_callback"], None)
    d["sample"] = {
        "label": row["sampled_label"],
        "version": row["sample_version"],
        "signoff_id": row["sampled_signoff_id"],
        "token": row["callback_token"],
    }
    fb = db.execute("SELECT reviewed, version, effective_signoff_id FROM feedback WHERE id=?",
                    (row["feedback_id"],)).fetchone()
    d["current_effective"] = (
        {"label": fb["reviewed"], "version": fb["version"] or 0,
         "signoff_id": fb["effective_signoff_id"]} if fb else None
    )
    d["label_drift"] = bool(fb and fb["reviewed"] and row["sampled_label"] and fb["reviewed"] != row["sampled_label"])
    d["stale_sample"] = bool(fb and (fb["version"] or 0) > (row["sample_version"] or 0))
    return d


def create_evaluation(payload: dict[str, Any]) -> dict[str, Any]:
    feedback_id = _as_int(_pick(payload, ["feedback_id", "item_id", "id"]))
    if feedback_id is None and payload.get("text"):
        db0 = connect()
        try:
            r = db0.execute("SELECT id FROM feedback WHERE text=? ORDER BY id DESC LIMIT 1",
                            (str(payload["text"]),)).fetchone()
            feedback_id = r["id"] if r else None
        finally:
            db0.close()
    if feedback_id is None:
        raise ConflictError(422, "启动候选评估需要 feedback_id")
    evaluator = str(_pick(payload, ["evaluator", "评估方", "评估员", "operator"], "候选评估员")).strip()
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        fb = db.execute("SELECT * FROM feedback WHERE id=?", (feedback_id,)).fetchone()
        if not fb:
            db.rollback()
            raise ConflictError(404, "反馈不存在")
        sampled_label = _pick(payload, ["sample_label", "label", "sampled_label"]) or fb["reviewed"] or fb["suggested"]
        sampled_signoff_id = fb["effective_signoff_id"] if (fb["reviewed"] == sampled_label) else None
        seq = _seq(db, "evaluations")
        eval_no = f"EVAL-{_today()}-{seq:04d}"
        token = secrets.token_hex(12)
        now = _now()
        cur = db.execute(
            "INSERT INTO evaluations(eval_no,feedback_id,text,evaluator,signer,sampled_label,"
            "sample_version,sampled_signoff_id,callback_token,status,created_at,sampled_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (eval_no, feedback_id, fb["text"], evaluator, evaluator, sampled_label,
             fb["version"] or 0, sampled_signoff_id, token, "sampled", now, now),
        )
        eid = cur.lastrowid
        _event(db, fb["conflict_id"], feedback_id, "evaluation_sampled", evaluator, sampled_label,
               {"eval_no": eval_no, "sample_version": fb["version"] or 0, "callback_token": token})
        db.commit()
        row = db.execute("SELECT * FROM evaluations WHERE id=?", (eid,)).fetchone()
        return {"ok": True, "message": f"候选评估 {eval_no} 已读取样标签「{sampled_label}」，评估方尚未确认",
                "evaluation": _evaluation_view(db, row)}
    except HTTPException:
        db.rollback()
        raise
    finally:
        db.close()


def list_evaluations() -> dict[str, Any]:
    db = connect()
    try:
        rows = db.execute("SELECT * FROM evaluations ORDER BY id DESC LIMIT 200").fetchall()
        return {"items": [_evaluation_view(db, r) for r in rows], "total": len(rows)}
    finally:
        db.close()


def _get_eval(db: sqlite3.Connection, eval_id: str) -> sqlite3.Row:
    row = db.execute("SELECT * FROM evaluations WHERE id=? OR eval_no=?",
                    (_as_int(eval_id) or -1, str(eval_id))).fetchone()
    if not row:
        raise ConflictError(404, "候选评估不存在")
    return row


def pause_evaluation(eval_id: str) -> dict[str, Any]:
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        row = _get_eval(db, eval_id)
        db.execute("UPDATE evaluations SET paused=1, status='paused', paused_at=? WHERE id=?", (_now(), row["id"]))
        _event(db, None, row["feedback_id"], "evaluation_callback_paused", row["evaluator"], row["sampled_label"],
               {"eval_no": row["eval_no"]})
        db.commit()
        return {"ok": True, "message": f"评估 {row['eval_no']} 的回调已暂停",
                "evaluation": _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone())}
    except HTTPException:
        db.rollback()
        raise
    finally:
        db.close()


def resume_evaluation(eval_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        row = _get_eval(db, eval_id)
        ctx = {"resumed_at": _now(), "from_conflict_page": bool(_truthy(payload.get("from_conflict", payload.get("from_conflict_page", True))))}
        if payload.get("conflict_id") is not None:
            ctx["conflict_id"] = payload["conflict_id"]
        db.execute("UPDATE evaluations SET paused=0, status='running', resumed_at=?, resume_context=? WHERE id=?",
                   (_now(), _json_dumps(ctx), row["id"]))
        fresh = db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone()
        view = _evaluation_view(db, fresh)
        _event(db, _as_int(payload.get("conflict_id")), row["feedback_id"], "evaluation_resumed_from_conflict",
              row["evaluator"], None, ctx)
        db.commit()
        return {"ok": True,
                "message": "已从冲突页恢复评估回调；请按当前生效版本处理，旧回调将被版本围栏拦截",
                "evaluation": view,
                "current_effective": view["current_effective"],
                "stale_sample": view["stale_sample"]}
    except HTTPException:
        db.rollback()
        raise
    finally:
        db.close()


def set_disposition(eval_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    choice = str(_pick(payload, ["choice", "disposition", "decision", "option", "处置"], "")).strip().lower()
    attach_aliases = {"attach", "attach_correction", "keep", "keep_with_correction", "retain",
                      "保留取样", "保留当次取样", "附更正", "保留取样并附更正", "a"}
    rerun_aliases = {"rerun", "exit", "exit_and_rerun", "withdraw", "re_evaluate", "reevaluate",
                     "退出样本", "退出该样本", "补评", "退出后补评", "b"}
    if choice in attach_aliases:
        kind = "attach_correction"
    elif choice in rerun_aliases:
        kind = "exit_and_rerun"
    else:
        raise ConflictError(422, "处置方式必须是 attach_correction（保留取样并附更正）或 exit_and_rerun（退出样本后补评）")

    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        row = _get_eval(db, eval_id)
        fb = db.execute("SELECT * FROM feedback WHERE id=?", (row["feedback_id"],)).fetchone()
        now = _now()
        current_label = fb["reviewed"]
        current_signoff = None
        if fb["effective_signoff_id"]:
            current_signoff = db.execute("SELECT * FROM signoffs WHERE id=?", (fb["effective_signoff_id"],)).fetchone()
        sampled_signoff = None
        if row["sampled_signoff_id"]:
            sampled_signoff = db.execute("SELECT * FROM signoffs WHERE id=?", (row["sampled_signoff_id"],)).fetchone()

        if kind == "attach_correction":
            # 方案 A：保留当次取样（签字人=原取样签认经办人），把生效后的更正附在同一条评估上
            signer = str(_pick(payload, ["signer", "签字人"], None) or
                         (sampled_signoff["reviewer"] if sampled_signoff else row["evaluator"]))
            correction = {
                "attached_at": now,
                "sampled_label": row["sampled_label"],
                "sampled_signoff_id": row["sampled_signoff_id"],
                "correction_label": current_label,
                "correction_signoff_id": fb["effective_signoff_id"],
                "correction_reviewer": current_signoff["reviewer"] if current_signoff else None,
                "conflict_id": fb["conflict_id"],
                "note": "保留当次取样，不退出样本；更正作为附件随评估留痕",
            }
            pending = [
                {"item": f"附更正核对：原取样标签「{row['sampled_label']}」与生效标签「{current_label}」并存留痕",
                 "owner": "冲突核对员", "type": "correction_attachment"},
                {"item": "评估方确认当次取样并签署附更正结论", "owner": row["evaluator"], "type": "evaluation_confirm"},
            ]
            db.execute(
                "UPDATE evaluations SET disposition=?, status='kept_with_correction', sample_retained=1,"
                " signer=?, pending_rechecks=?, correction_json=?, decided_at=? WHERE id=?",
                (kind, signer, _json_dumps(pending), _json_dumps(correction), now, row["id"]),
            )
            _event(db, fb["conflict_id"], row["feedback_id"], "eval_disposition_attach", signer, current_label,
                   {"eval_no": row["eval_no"], "signer": signer, "pending": pending})
            db.commit()
            view = _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone())
            return {
                "ok": True, "outcome": kind, "disposition": kind,
                "message": "已保留当次取样并附更正；该处置的签字人与待复查项如下",
                "evaluation": view, "signer": signer, "签字人": signer,
                "sample_retained": True, "correction_attached": correction,
                "pending_rechecks": pending, "待复查项": [p["item"] for p in pending],
            }

        # 方案 B：退出旧样本，按当前生效标签新建补评
        old_signer = sampled_signoff["reviewer"] if sampled_signoff else row["evaluator"]
        db.execute(
            "UPDATE evaluations SET disposition=?, status='withdrawn_rerun', sample_retained=0,"
            " signer=?, pending_rechecks=?, decided_at=? WHERE id=?",
            (kind, old_signer, _json_dumps([
                {"item": f"旧取样「{row['sampled_label']}」退出并核销，禁止旧回调回写", "owner": row["evaluator"]},
            ]), now, row["id"]),
        )
        new_evaluator = str(_pick(payload, ["evaluator", "补评人", "rechecker"], "补评员")).strip()
        new_signer = str(_pick(payload, ["signer", "签字人"], None) or
                         (current_signoff["reviewer"] if current_signoff else new_evaluator))
        seq = _seq(db, "evaluations")
        new_no = f"EVAL-{_today()}-{seq:04d}"
        token = secrets.token_hex(12)
        pending = [
            {"item": f"按生效标签「{current_label}」重新取样并完成补评", "owner": new_evaluator, "type": "rerun_evaluate"},
            {"item": f"旧评估 {row['eval_no']} 的中性取样核销，旧回调作废", "owner": row["evaluator"], "type": "old_sample_writeoff"},
        ]
        cur = db.execute(
            "INSERT INTO evaluations(eval_no,feedback_id,text,evaluator,signer,sampled_label,"
            "sample_version,sampled_signoff_id,callback_token,status,disposition,sample_retained,"
            "rerun_of,pending_rechecks,created_at,sampled_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (new_no, row["feedback_id"], row["text"], new_evaluator, new_signer, current_label,
             fb["version"] or 0, fb["effective_signoff_id"], token, "sampled", "exit_and_rerun", 1,
             row["id"], _json_dumps(pending), now, now),
        )
        new_id = cur.lastrowid
        _event(db, fb["conflict_id"], row["feedback_id"], "eval_exit_and_rerun", new_signer, current_label,
               {"old_eval_no": row["eval_no"], "new_eval_no": new_no, "new_signer": new_signer})
        db.commit()
        old_view = _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone())
        new_view = _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (new_id,)).fetchone())
        return {
            "ok": True, "outcome": kind, "disposition": kind,
            "message": "已退出原取样并按生效标签创建补评；新补评的签字人与待复查项与附更正方案不同",
            "evaluation": new_view, "old_evaluation": old_view, "new_evaluation": new_view,
            "signer": new_signer, "签字人": new_signer,
            "sample_retained": False, "rerun_of": row["eval_no"],
            "pending_rechecks": pending, "待复查项": [p["item"] for p in pending],
        }
    except HTTPException:
        db.rollback()
        raise
    finally:
        db.close()


def evaluation_callback(eval_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    db = connect()
    try:
        db.execute("BEGIN IMMEDIATE")
        row = _get_eval(db, eval_id)
        now = _now()
        fb = db.execute("SELECT * FROM feedback WHERE id=?", (row["feedback_id"],)).fetchone()
        callback_label = _pick(payload, ["label", "result_label", "verdict", "result", "回调标签"])
        callback_label = str(callback_label).strip() if callback_label is not None else None
        apply_write = _truthy(_pick(payload, ["apply", "apply_label", "writeback", "write_effective",
                                             "persist", "回写", "写回生效值"]))
        epoch = _as_int(_pick(payload, ["base_version", "expected_version", "sample_version",
                                        "version", "callback_version", "epoch"]))
        if epoch is None:
            epoch = row["sample_version"] or 0
        token = _pick(payload, ["callback_token", "token"])
        token_ok = True
        if token and row["callback_token"] and str(token) != row["callback_token"]:
            token_ok = False

        callback_record = {"at": now, "label": callback_label, "epoch": epoch, "apply": apply_write,
                           "token_ok": token_ok, "payload": {k: v for k, v in payload.items() if k != "callback_token"}}

        # 暂停中的回调只排队，不做任何写回
        if row["paused"]:
            db.execute("UPDATE evaluations SET last_callback=? WHERE id=?",
                       (_json_dumps({**callback_record, "queued": True}), row["id"]))
            _event(db, fb["conflict_id"], row["feedback_id"], "evaluation_callback_queued_paused",
                   row["evaluator"], callback_label, {"eval_no": row["eval_no"]})
            db.commit()
            return {"ok": True, "accepted": False, "queued": True, "paused": True,
                    "message": "评估回调处于暂停状态，已登记排队；恢复后按版本围栏校验",
                    "evaluation": _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone())}

        current_version = fb["version"] or 0
        stale = epoch < current_version or (not token_ok)
        if apply_write and stale:
            # 旧回调：拒绝回写线上生效值
            callback_record["fenced"] = True
            callback_record["code"] = "STALE_CALLBACK" if epoch < current_version else "TOKEN_MISMATCH"
            db.execute("UPDATE evaluations SET last_callback=? WHERE id=?",
                       (_json_dumps(callback_record), row["id"]))
            _event(db, fb["conflict_id"], row["feedback_id"], "stale_callback_fenced",
                   row["evaluator"], callback_label,
                   {"eval_no": row["eval_no"], "epoch": epoch, "current_version": current_version,
                    "effective_label": fb["reviewed"]})
            db.commit()
            return {
                "ok": False, "accepted": False, "fenced": True, "code": callback_record["code"],
                "message": ("旧评估回调基于过期取样版本，已被版本围栏拒绝；线上生效标签保持不变，"
                            "不会被悄悄改回"),
                "evaluation_id": row["id"], "eval_no": row["eval_no"],
                "attempted_label": callback_label, "epoch_version": epoch,
                "effective": {"label": fb["reviewed"], "version": current_version},
                "current_effective": {"label": fb["reviewed"], "version": current_version},
            }

        if apply_write and callback_label in LABELS:
            # 版本匹配的条件写回（CAS）：WHERE version=epoch，并发下只有一笔能生效
            cur = db.execute(
                "UPDATE feedback SET reviewed=?, effective_label=?, version=?, updated_at=?"
                " WHERE id=? AND version=?",
                (callback_label, callback_label, current_version + 1, now, row["feedback_id"], epoch),
            )
            if cur.rowcount != 1:
                db.execute("UPDATE evaluations SET last_callback=? WHERE id=?",
                           (_json_dumps({**callback_record, "fenced": True, "code": "VERSION_CAS_FAILED"}), row["id"]))
                db.commit()
                return {"ok": False, "accepted": False, "fenced": True, "code": "VERSION_CAS_FAILED",
                        "message": "回调写回时版本已变化，条件更新未命中，生效值未被修改",
                        "effective": {"label": fb["reviewed"], "version": current_version}}
            db.execute("UPDATE evaluations SET result_label=?, status='confirmed', confirmed_at=?, last_callback=?"
                       " WHERE id=?",
                       (callback_label, now, _json_dumps({**callback_record, "applied": True}), row["id"]))
            _event(db, fb["conflict_id"], row["feedback_id"], "evaluation_callback_applied",
                   row["evaluator"], callback_label, {"eval_no": row["eval_no"], "version": current_version + 1})
            db.commit()
            return {"ok": True, "accepted": True, "fenced": False, "applied": True,
                    "message": "评估回调已按匹配版本写回生效标签",
                    "evaluation": _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone()),
                    "effective": {"label": callback_label, "version": current_version + 1}}

        # 普通回调：记录评估结论（评估方确认），不直接改人工生效值
        db.execute("UPDATE evaluations SET result_label=?, status='confirmed', confirmed_at=?, last_callback=?"
                   " WHERE id=?",
                   (callback_label, now, _json_dumps(callback_record), row["id"]))
        drift = bool(callback_label and fb["reviewed"] and callback_label != fb["reviewed"])
        _event(db, fb["conflict_id"], row["feedback_id"], "evaluation_callback_confirmed",
               row["evaluator"], callback_label, {"eval_no": row["eval_no"], "label_drift": drift})
        db.commit()
        view = _evaluation_view(db, db.execute("SELECT * FROM evaluations WHERE id=?", (row["id"],)).fetchone())
        return {"ok": True, "accepted": True, "fenced": False, "label_drift": drift,
                "message": "评估回调已记录；人工生效标签以冲突裁决链为准",
                "evaluation": view, "current_effective": view["current_effective"]}
    except HTTPException:
        db.rollback()
        raise
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# HTTP 路由
# --------------------------------------------------------------------------- #
async def _body(request: Request) -> dict[str, Any]:
    try:
        data = await request.json()
    except Exception:  # noqa: BLE001
        return {}
    return data if isinstance(data, dict) else {}


@router.post("/signoffs")
async def create_signoff(request: Request) -> dict[str, Any]:
    return submit_signoff(await _body(request))


@router.get("/signoffs")
async def get_signoffs(request: Request) -> dict[str, Any]:
    q = request.query_params
    return list_signoffs(
        feedback_id=_as_int(q.get("feedback_id", q.get("item_id"))),
        conflict_id=_as_int(q.get("conflict_id")),
        reviewer=q.get("reviewer"),
    )


@router.get("/requests/{key}")
async def get_request(key: str) -> dict[str, Any]:
    return get_request_receipt(key)


@router.get("/receipts/{key}")
async def get_receipt(key: str) -> dict[str, Any]:
    return get_request_receipt(key)


@router.get("/signoffs/{key}")
async def get_signoff(key: str) -> dict[str, Any]:
    return get_request_receipt(key)


@router.get("/conflicts")
async def get_conflicts(request: Request) -> dict[str, Any]:
    q = request.query_params
    return list_conflicts(status=q.get("status"), feedback_id=_as_int(q.get("feedback_id")))


@router.get("/conflicts/{conflict_id}")
async def get_conflict(conflict_id: str) -> dict[str, Any]:
    db = connect()
    try:
        cid = _as_int(conflict_id)
        row = db.execute("SELECT id FROM conflicts WHERE id=? OR conflict_no=?",
                         (cid if cid is not None else -1, conflict_id)).fetchone()
        if not row:
            raise ConflictError(404, "冲突核对单不存在")
        return {"ok": True, "conflict": _conflict_detail(db, row["id"])}
    finally:
        db.close()


@router.get("/conflict/{conflict_id}")
async def get_conflict_singular(conflict_id: str) -> dict[str, Any]:
    return await get_conflict(conflict_id)


@router.post("/conflicts/{conflict_id}/confirm")
async def confirm_conflict_route(conflict_id: str, request: Request) -> dict[str, Any]:
    return confirm_conflict(conflict_id, await _body(request))


@router.post("/conflicts/{conflict_id}/resolve")
async def resolve_conflict_route(conflict_id: str, request: Request) -> dict[str, Any]:
    return confirm_conflict(conflict_id, await _body(request))


@router.get("/feedback/{feedback_id}/conflict")
async def feedback_conflict(feedback_id: int, request: Request) -> dict[str, Any]:
    q = request.query_params
    return check_feedback_conflict(
        feedback_id,
        base_version=_as_int(q.get("base_version", q.get("expected_version"))),
        base_label=q.get("base_label", q.get("expected_label", q.get("page_label"))),
    )


@router.get("/items/{feedback_id}/conflict")
async def item_conflict(feedback_id: int, request: Request) -> dict[str, Any]:
    return await feedback_conflict(feedback_id, request)


@router.post("/feedback/{feedback_id}/conflict/check")
async def feedback_conflict_check_post(feedback_id: int, request: Request) -> dict[str, Any]:
    body = await _body(request)
    return check_feedback_conflict(
        feedback_id,
        base_version=_as_int(_pick(body, ["base_version", "expected_version", "version"])),
        base_label=_pick(body, ["base_label", "expected_label", "page_label"]),
    )


@router.post("/items/{feedback_id}/conflict/check")
async def item_conflict_check_post(feedback_id: int, request: Request) -> dict[str, Any]:
    return await feedback_conflict_check_post(feedback_id, request)


@router.get("/{feedback_id}/conflict")
async def bare_feedback_conflict(feedback_id: int, request: Request) -> dict[str, Any]:
    return await feedback_conflict(feedback_id, request)


@router.post("/feedback/{feedback_id}/conflict/confirm")
async def feedback_conflict_confirm(feedback_id: int, request: Request) -> dict[str, Any]:
    payload = await _body(request)
    db = connect()
    try:
        c = _find_conflict_for_feedback(db, feedback_id, CONFLICT_OPEN)
        if not c:
            raise ConflictError(404, "该反馈没有待核对的冲突")
        cid = c["id"]
    finally:
        db.close()
    return confirm_conflict(str(cid), payload)


@router.post("/{feedback_id}/conflict/confirm")
async def bare_feedback_conflict_confirm(feedback_id: int, request: Request) -> dict[str, Any]:
    return await feedback_conflict_confirm(feedback_id, request)


@router.get("/pending")
async def pending(request: Request) -> dict[str, Any]:
    return list_pending(request.query_params.get("kind", "all"))


@router.get("/pending-reviews")
async def pending_reviews(request: Request) -> dict[str, Any]:
    return list_pending(request.query_params.get("kind", "all"))


@router.get("/review-queue")
async def review_queue(request: Request) -> dict[str, Any]:
    return list_pending(request.query_params.get("kind", "all"))


@router.get("/queue")
async def queue(request: Request) -> dict[str, Any]:
    return list_pending(request.query_params.get("kind", "all"))


@router.get("/reviews/pending")
async def reviews_pending(request: Request) -> dict[str, Any]:
    return list_pending(request.query_params.get("kind", "all"))


@router.get("/workbench")
async def workbench() -> dict[str, Any]:
    return workbench_snapshot()


@router.get("/training/rules")
async def training_rules_route() -> dict[str, Any]:
    return training_rules()


@router.get("/calibration/rules")
async def calibration_rules_route() -> dict[str, Any]:
    return training_rules()


@router.get("/rules/training")
async def rules_training_route() -> dict[str, Any]:
    return training_rules()


@router.get("/training/samples")
async def training_samples_route() -> dict[str, Any]:
    return training_samples()


@router.get("/calibration/rounds")
async def calibration_rounds_list() -> dict[str, Any]:
    return list_rounds()


@router.post("/calibration/rounds")
async def calibration_round_create(request: Request) -> dict[str, Any]:
    return create_round(await _body(request))


@router.get("/calibration/rounds/{round_id}")
async def calibration_round_get(round_id: str) -> dict[str, Any]:
    db = connect()
    try:
        rid = _as_int(round_id)
        row = db.execute("SELECT id FROM calibration_rounds WHERE id=? OR round_no=?",
                          (rid if rid is not None else -1, round_id)).fetchone()
        if not row:
            raise ConflictError(404, "校准轮次不存在")
        return {"ok": True, "round": _round_view(db, row["id"])}
    finally:
        db.close()


@router.post("/calibration/rounds/{round_id}/write-off")
async def calibration_write_off(round_id: str, request: Request) -> dict[str, Any]:
    return write_off(round_id, await _body(request))


@router.post("/calibration/rounds/{round_id}/settle")
async def calibration_settle(round_id: str, request: Request) -> dict[str, Any]:
    return write_off(round_id, await _body(request))


@router.post("/calibration/write-off")
async def calibration_write_off_default(request: Request) -> dict[str, Any]:
    return write_off(None, await _body(request))


@router.post("/conflicts/{conflict_id}/write-off")
async def conflict_write_off(conflict_id: str, request: Request) -> dict[str, Any]:
    payload = await _body(request)
    payload["conflict_id"] = conflict_id
    return write_off(None, payload)


@router.post("/feedback/{feedback_id}/write-off")
async def feedback_write_off(feedback_id: int, request: Request) -> dict[str, Any]:
    payload = await _body(request)
    payload["feedback_id"] = feedback_id
    return write_off(None, payload)


@router.post("/evaluations")
async def evaluation_create(request: Request) -> dict[str, Any]:
    return create_evaluation(await _body(request))


@router.get("/evaluations")
async def evaluation_list() -> dict[str, Any]:
    return list_evaluations()


@router.get("/evaluations/{eval_id}")
async def evaluation_get(eval_id: str) -> dict[str, Any]:
    db = connect()
    try:
        row = _get_eval(db, eval_id)
        return {"ok": True, "evaluation": _evaluation_view(db, row)}
    finally:
        db.close()


@router.post("/evaluations/{eval_id}/pause")
async def evaluation_pause(eval_id: str) -> dict[str, Any]:
    return pause_evaluation(eval_id)


@router.post("/evaluations/{eval_id}/resume")
async def evaluation_resume(eval_id: str, request: Request) -> dict[str, Any]:
    return resume_evaluation(eval_id, await _body(request))


@router.post("/evaluations/{eval_id}/disposition")
async def evaluation_disposition(eval_id: str, request: Request) -> dict[str, Any]:
    return set_disposition(eval_id, await _body(request))


@router.post("/evaluations/{eval_id}/callback")
async def evaluation_callback_route(eval_id: str, request: Request) -> dict[str, Any]:
    return evaluation_callback(eval_id, await _body(request))


@router.post("/evaluations/{eval_id}/confirm")
async def evaluation_confirm_route(eval_id: str, request: Request) -> dict[str, Any]:
    # 评估方确认已读走的取样（不涉及生效值写回）；回调记录复用同一状态机
    payload = await _body(request)
    payload.setdefault("label", None)
    return evaluation_callback(eval_id, payload)
