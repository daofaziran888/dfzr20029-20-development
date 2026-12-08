"""dfzr 人工复核并发冲突核对 —— 场景验收测试。

覆盖需求中的全部关键场景：
- 乙先签中性、甲凭旧页面签正面：冲突核对、真实生效结果、请求/回执、相邻编号不冲突；
- 未获确认的建议不进入训练输入；同文本第三窗口预测与工作台/近期列表口径一致；
- 重试原签认找回同一次裁决，不覆盖已看到的生效意见；
- 只有显式确认后的更正才生成新的有效人工意见；
- 校准轮名额上限核销，两个真实签认分别得到补核条件与结果；
- 候选评估两种处置（附更正 / 退出补评）签字人与待复查项不同；
- 暂停-恢复后旧回调被版本围栏拒绝，不能把生效值改回去；
- 既有已复核样本保留。
"""
from __future__ import annotations

import sqlite3

import pytest
from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)

COMPLAINT = "晨班客诉：客服态度恶劣，退货流程卡住，用户非常不满要求处理"
PRAISE = "同一反馈文本用于第三个窗口的相同文本预测场景"


@pytest.fixture
def triage_db(tmp_path, monkeypatch):
    db_path = tmp_path / "triage_conflict_test.sqlite3"
    monkeypatch.setenv("TRIAGE_DB", str(db_path))
    return db_path


def predict(text: str = COMPLAINT) -> dict:
    resp = client.post("/api/triage/predict", json={"text": text})
    assert resp.status_code == 200, resp.text
    return resp.json()


def review(item_id: int, label: str, reviewer: str | None = None, **extra) -> dict:
    body: dict = {"label": label}
    if reviewer is not None:
        body["reviewer"] = reviewer
    body.update(extra)
    resp = client.post(f"/api/triage/{item_id}/review", json=body)
    assert resp.status_code == 200, resp.text
    return resp.json()


def conflict_of(feedback_id: int) -> dict:
    resp = client.get(f"/api/triage/feedback/{feedback_id}/conflict")
    assert resp.status_code == 200, resp.text
    return resp.json()


class TestConflictReconciliation:
    def test_first_signoff_is_effective_with_request_and_receipt(self, triage_db):
        item = predict("公司发布技术白皮书供行业参考分析使用")
        data = review(item["id"], "中性", reviewer="乙")
        assert data["outcome"] == "effective"
        assert data["applied"] is True
        assert data["reviewed"] == "中性"
        assert data["receipt_no"].startswith("RCPT-")
        assert data["request_id"].startswith("REQ-")
        # 凭请求号/回执可以找回该笔请求与回执
        got = client.get(f"/api/triage/requests/{data['request_id']}")
        assert got.status_code == 200
        body = got.json()
        assert body["receipt"]["receipt_no"] == data["receipt_no"]
        assert body["request"]["label"] == "中性"
        got2 = client.get(f"/api/triage/receipts/{data['receipt_no']}")
        assert got2.status_code == 200
        assert got2.json()["signoff"]["reviewer"] == "乙"

    def test_stale_page_conflict_keeps_earlier_effective_and_check_returns_truth(self, triage_db):
        item = predict(COMPLAINT)
        fid = item["id"]

        yi = review(fid, "中性", reviewer="乙", shift="晨班")
        assert yi["reviewed"] == "中性"
        effective_version = yi["effective"]["version"]
        assert effective_version == 1

        # 甲仍凭旧页面（打开时没有签认：base_label=None, base_version=0）提交正面
        jia = review(
            fid, "正面", reviewer="甲", shift="晚班",
            base_label=None, base_version=0,
        )
        assert jia["outcome"] == "conflict"
        assert jia["applied"] is False
        assert jia["conflict_detected"] is True
        # 响应里的 reviewed 是裁决后的真实生效标签，而不是甲提交的正面
        assert jia["reviewed"] == "中性"
        assert jia["effective"]["label"] == "中性"
        cid = jia["conflict"]["id"]
        assert jia["conflict"]["status"] == "open"
        labels = {(e["reviewer"], e["label"], e["status"]) for e in jia["conflict"]["entries"]}
        assert ("乙", "中性", "effective") in labels
        assert ("甲", "正面", "conflict") in labels

        # 旧窗口调用冲突核对，能取得本次办理的真实结果
        check = conflict_of(fid)
        assert check["is_stale"] is True
        assert check["current"]["label"] == "中性"
        assert check["current"]["version"] == 1
        assert check["conflict"]["id"] == cid

        detail = client.get(f"/api/triage/conflicts/{cid}").json()["conflict"]
        assert detail["effective_label"] == "中性"
        assert len(detail["claims"]) == 2

        # 甲在收到结论前，可凭自己的请求与回执确认冲突
        receipt = client.get(f"/api/triage/requests/{jia['request_id']}").json()
        assert receipt["conflict"]["id"] == cid
        assert receipt["adjudication"]["outcome"] == "conflict"

        # 第三个窗口用相同文本预测：采用实际生效的中性（自匹配入样证据）
        third = predict(COMPLAINT)
        assert third["suggested"] == "中性"

        # 近期列表与工作台显示一致的已生效标签
        recent = client.get("/api/triage/recent").json()
        row = next(r for r in recent["items"] if r["id"] == fid)
        assert row["reviewed"] == "中性"
        assert row["effective_label"] == "中性"
        assert row["conflict_status"] == "open"
        bench = client.get("/api/triage/workbench").json()
        assert bench["consistent"] is True
        brow = next(r for r in bench["items"] if r["id"] == fid)
        assert brow["effective_label"] == "中性"

        # 冲突中未获确认的正面不能进入后续模型输入证据
        samples = client.get("/api/triage/training/samples").json()
        mine = [e for e in samples["evidence"] if e["feedback_id"] == fid]
        assert len(mine) == 1 and mine[0]["label"] == "中性"
        excluded = {(e["reviewer"], e["label"]) for e in samples["excluded_unconfirmed"]}
        assert ("甲", "正面") in excluded

        # 冲突结果已同步到模型待复核清单
        pending = client.get("/api/triage/pending?kind=conflict").json()
        assert any(c["id"] == cid for c in pending["conflicts"])
        assert pending["counts"]["conflict"] >= 1

    def test_adjacent_ids_do_not_trigger_conflict(self, triage_db):
        f1 = predict("相邻编号测试文本甲条目的内容与情感表达")
        f2 = predict("相邻编号测试文本乙条目的内容与情感表达")
        assert f2["id"] == f1["id"] + 1

        review(f1["id"], "中性", reviewer="乙")
        c1 = review(f1["id"], "正面", reviewer="甲", base_version=0)
        assert c1["outcome"] == "conflict"
        cid1 = c1["conflict"]["id"]

        # 相邻的下一条反馈首次签正面，不与 f1 的冲突发生任何关联
        first_f2 = review(f2["id"], "正面", reviewer="丙")
        assert first_f2["outcome"] == "effective"
        assert first_f2["reviewed"] == "正面"

        check_f2 = conflict_of(f2["id"])
        assert check_f2["conflict"] is None
        assert check_f2["current"]["label"] == "正面"

        c1_detail = client.get(f"/api/triage/conflicts/{cid1}").json()["conflict"]
        assert all(e["feedback_id"] == f1["id"] for e in c1_detail["entries"])
        conflicts_f1 = client.get(f"/api/triage/conflicts?feedback_id={f1['id']}").json()
        assert [c["id"] for c in conflicts_f1["items"]] == [cid1]
        conflicts_f2 = client.get(f"/api/triage/conflicts?feedback_id={f2['id']}").json()
        assert conflicts_f2["items"] == []

    def test_retry_original_signoff_returns_same_adjudication(self, triage_db):
        item = predict(COMPLAINT)
        fid = item["id"]
        review(fid, "中性", reviewer="乙")
        payload = {"label": "正面", "reviewer": "甲", "base_label": None, "base_version": 0}
        first = client.post(f"/api/triage/{fid}/review", json=payload).json()
        cid = first["conflict"]["id"]
        receipt_no = first["receipt_no"]
        request_id = first["request_id"]

        signoffs_before = client.get(f"/api/triage/signoffs?feedback_id={fid}").json()["total"]

        # 一侧丢了回复：原样重试（不带显式幂等键，靠内容指纹找回同一裁决）
        retry = client.post(f"/api/triage/{fid}/review", json=payload).json()
        assert retry["idempotent_replay"] is True
        assert retry["conflict"]["id"] == cid
        assert retry["receipt_no"] == receipt_no
        assert retry["request_id"] == request_id
        assert retry["reviewed"] == "中性"

        signoffs_after = client.get(f"/api/triage/signoffs?feedback_id={fid}").json()["total"]
        assert signoffs_after == signoffs_before

        # 带相同 client 请求号的重试：在另一笔反馈上验证请求号幂等
        keyed_item = predict("请求号幂等场景的独立客诉文本内容")
        kfid = keyed_item["id"]
        review(kfid, "中性", reviewer="乙")
        keyed_payload = {"feedback_id": kfid, "label": "正面", "reviewer": "甲",
                         "request_id": "CLIENT-REQ-001", "base_version": 0}
        keyed = client.post("/api/triage/signoffs", json=keyed_payload).json()
        assert keyed["outcome"] == "conflict"
        keyed_cid = keyed["conflict"]["id"]
        keyed_retry = client.post("/api/triage/signoffs", json=keyed_payload).json()
        assert keyed_retry["idempotent_replay"] is True
        assert keyed_retry["request_id"] == "CLIENT-REQ-001"
        assert keyed_retry["conflict"]["id"] == keyed_cid
        assert client.get("/api/triage/requests/CLIENT-REQ-001").status_code == 200
        assert client.get(f"/api/triage/signoffs?feedback_id={kfid}").json()["total"] == 2

        # 人已看到的生效意见没有被重试覆盖
        assert conflict_of(fid)["current"]["label"] == "中性"

    def test_explicit_confirmation_correction_becomes_new_effective_opinion(self, triage_db):
        item = predict(COMPLAINT)
        fid = item["id"]
        review(fid, "中性", reviewer="乙")
        jia = review(fid, "正面", reviewer="甲", base_version=0)
        cid = jia["conflict"]["id"]

        # 未确认前：训练预测仍为中性
        assert predict(COMPLAINT)["suggested"] == "中性"

        # 甲从冲突页明确确认采纳自己的更正
        confirmed = client.post(
            f"/api/triage/conflicts/{cid}/confirm",
            json={"choice": "new", "reviewer": "甲"},
        )
        assert confirmed.status_code == 200, confirmed.text
        data = confirmed.json()
        assert data["outcome"] == "confirmed_correction"
        assert data["conflict"]["status"] == "confirmed"
        assert data["effective"]["label"] == "正面"
        assert data["effective"]["version"] == 2

        # 新生效意见签字人是甲；乙的旧意见在版本链上保留为 superseded
        detail = client.get(f"/api/triage/conflicts/{cid}").json()["conflict"]
        by_reviewer = {e["reviewer"]: e for e in detail["entries"]}
        assert by_reviewer["甲"]["status"] == "effective"
        assert by_reviewer["乙"]["status"] == "superseded"

        # 新预测采用生效后的标签
        assert predict(COMPLAINT)["suggested"] == "正面"
        recent = client.get("/api/triage/recent").json()
        row = next(r for r in recent["items"] if r["id"] == fid)
        assert row["reviewed"] == "正面" and row["version"] == 2

        samples = client.get("/api/triage/training/samples").json()
        mine = [e for e in samples["evidence"] if e["feedback_id"] == fid]
        assert mine[0]["label"] == "正面" and mine[0]["reviewer"] == "甲"

        # 重复确认幂等，不产生新版本
        again = client.post(f"/api/triage/conflicts/{cid}/confirm", json={"choice": "new"}).json()
        assert again["idempotent_replay"] is True
        assert conflict_of(fid)["current"]["version"] == 2

    def test_uphold_keeps_earlier_owner_responsibility(self, triage_db):
        item = predict(COMPLAINT)
        fid = item["id"]
        review(fid, "中性", reviewer="乙")
        jia = review(fid, "正面", reviewer="甲", base_version=0)
        cid = jia["conflict"]["id"]
        res = client.post(f"/api/triage/conflicts/{cid}/confirm",
                           json={"choice": "old", "reviewer": "冲突核对员"}).json()
        assert res["outcome"] == "upheld"
        assert conflict_of(fid)["current"]["label"] == "中性"
        detail = client.get(f"/api/triage/conflicts/{cid}").json()["conflict"]
        assert detail["resolution"] == "earlier_effective"
        jia_entry = next(e for e in detail["entries"] if e["reviewer"] == "甲")
        assert jia_entry["status"] == "upheld"


class TestCalibrationWriteOff:
    def _setup_conflict(self, db, text=COMPLAINT):
        item = predict(text)
        fid = item["id"]
        review(fid, "中性", reviewer="乙")
        jia = review(fid, "正面", reviewer="甲", base_version=0)
        return fid, jia["conflict"]["id"]

    def test_quota_one_accepts_effective_and_gives_recheck_for_both(self, triage_db):
        fid, cid = self._setup_conflict(triage_db)
        rnd = client.post("/api/triage/calibration/rounds", json={"quota": 1}).json()
        rid = rnd["round"]["id"]

        wo = client.post(f"/api/triage/calibration/rounds/{rid}/write-off",
                        json={"conflict_id": cid})
        assert wo.status_code == 200, wo.text
        data = wo.json()
        assert data["quota"] == 1
        assert data["admitted_count"] == 1
        assert data["remaining_slots"] == 0
        assert len(data["entries"]) == 2

        by_reviewer = {e["reviewer"]: e for e in data["entries"]}
        yi = by_reviewer["乙"]
        jia = by_reviewer["甲"]
        assert yi["admitted"] is True and yi["recheck_result"] == "无需补核"
        assert yi["evidence_in_scope"] is True
        assert jia["admitted"] is False
        assert jia["recheck_result"] == "待补核"
        assert "冲突" in jia["recheck_condition"] or "确认" in jia["recheck_condition"]
        # 中文核销结果分别给出补核条件与结果
        cn = {row["经办人"]: row for row in data["核销结果"]}
        assert cn["乙"]["补核结果"] == "无需补核"
        assert cn["甲"]["补核结果"] == "待补核"
        assert cn["甲"]["补核条件"]

        # 补核项进入待复核清单
        pending = client.get("/api/triage/pending?kind=recheck").json()
        assert any(r["signoff_id"] == jia["signoff_id"] for r in pending["rechecks"])

    def test_quota_zero_exhausts_all_slots(self, triage_db):
        fid, cid = self._setup_conflict(triage_db, text="配额为零场景的客诉文本内容测试")
        rnd = client.post("/api/triage/calibration/rounds", json={"quota": 0}).json()
        rid = rnd["round"]["id"]
        data = client.post(f"/api/triage/calibration/rounds/{rid}/write-off",
                          json={"conflict_id": cid}).json()
        assert data["admitted_count"] == 0
        assert all(e["recheck_result"] == "待补核" for e in data["entries"])
        yi = next(e for e in data["entries"] if e["reviewer"] == "乙")
        assert yi["decision"] == "quota_exhausted"
        assert "名额上限为 0" in yi["recheck_condition"]

    def test_writeoff_after_confirmed_correction_admits_new_signer(self, triage_db):
        fid, cid = self._setup_conflict(triage_db, text="确认更正后核销场景的投诉文本内容")
        client.post(f"/api/triage/conflicts/{cid}/confirm", json={"choice": "new"})
        rnd = client.post("/api/triage/calibration/rounds", json={"quota": 1}).json()
        rid = rnd["round"]["id"]
        data = client.post(f"/api/triage/calibration/rounds/{rid}/write-off",
                          json={"feedback_id": fid}).json()
        by_reviewer = {e["reviewer"]: e for e in data["entries"]}
        assert by_reviewer["甲"]["admitted"] is True
        assert by_reviewer["甲"]["label"] == "正面"
        assert by_reviewer["乙"]["admitted"] is False
        assert by_reviewer["乙"]["recheck_result"] == "待补核"

    def test_rules_and_samples_endpoints_expose_thresholds(self, triage_db):
        rules = client.get("/api/triage/training/rules").json()
        assert rules["classify"]["similarity_threshold"] == 0.15
        assert rules["classify"]["margin_threshold"] == 0.04
        assert rules["calibration"]["default_quota"] == 1
        assert rules["conflict"]["identity_key"].startswith("feedback_id")


class TestCandidateEvaluation:
    def _setup_race(self, db, text=COMPLAINT):
        item = predict(text)
        fid = item["id"]
        review(fid, "中性", reviewer="乙")
        ev = client.post("/api/triage/evaluations",
                         json={"feedback_id": fid, "evaluator": "候选评估员A"}).json()
        assert ev["evaluation"]["sampled_label"] == "中性"
        assert ev["evaluation"]["sample_version"] == 1
        # 甲从旧页面正式提出更正并显式确认生效
        jia = review(fid, "正面", reviewer="甲", base_version=0)
        cid = jia["conflict"]["id"]
        client.post(f"/api/triage/conflicts/{cid}/confirm", json={"choice": "new", "reviewer": "甲"})
        return fid, cid, ev["evaluation"]["id"], ev["evaluation"]["eval_no"]

    def test_pause_resume_and_stale_callback_fenced(self, triage_db):
        fid, cid, eid, eno = self._setup_race(triage_db)

        paused = client.post(f"/api/triage/evaluations/{eid}/pause").json()
        assert paused["evaluation"]["paused"] == 1

        # 暂停期间旧回调只排队，不回写
        queued = client.post(f"/api/triage/evaluations/{eid}/callback",
                            json={"label": "中性", "base_version": 1, "apply": True}).json()
        assert queued["queued"] is True

        # 从冲突页恢复
        resumed = client.post(f"/api/triage/evaluations/{eid}/resume",
                              json={"from_conflict": True, "conflict_id": cid}).json()
        assert resumed["stale_sample"] is True
        assert resumed["current_effective"]["label"] == "正面"

        # 旧回调（基于 v1 中性取样）试图把生效值改回中性 → 围栏拒绝
        stale = client.post(f"/api/triage/evaluations/{eid}/callback",
                            json={"label": "中性", "base_version": 1, "apply": True}).json()
        assert stale["fenced"] is True
        assert stale["code"] == "STALE_CALLBACK"
        assert stale["effective"]["label"] == "正面"
        check = conflict_of(fid)
        assert check["current"]["label"] == "正面" and check["current"]["version"] == 2

        # 普通（不写回）回调可以记录评估结论
        cb = client.post(f"/api/triage/evaluations/{eid}/callback",
                         json={"label": "中性", "base_version": 1}).json()
        assert cb["accepted"] is True and cb["fenced"] is False
        assert cb["evaluation"]["status"] == "confirmed"

    def test_attach_correction_disposition_signer_and_items(self, triage_db):
        fid, cid, eid, eno = self._setup_race(triage_db, text="附更正处置场景的客诉文本内容")
        res = client.post(f"/api/triage/evaluations/{eid}/disposition",
                          json={"choice": "attach_correction"}).json()
        assert res["outcome"] == "attach_correction"
        assert res["sample_retained"] is True
        # 保留的是乙的中性取样，签字人为原签认经办人乙
        assert res["signer"] == "乙"
        assert res["evaluation"]["status"] == "kept_with_correction"
        assert res["correction_attached"]["correction_label"] == "正面"
        assert res["correction_attached"]["correction_reviewer"] == "甲"
        assert len(res["pending_rechecks"]) == 2
        assert any("附更正" in item for item in res["待复查项"])

    def test_exit_and_rerun_disposition_has_different_signer(self, triage_db):
        fid, cid, eid, eno = self._setup_race(triage_db, text="退出补评处置场景的客诉文本内容")
        res = client.post(f"/api/triage/evaluations/{eid}/disposition",
                          json={"choice": "exit_and_rerun", "evaluator": "补评员B"}).json()
        assert res["outcome"] == "exit_and_rerun"
        assert res["sample_retained"] is False
        # 新补评按生效后的正面取样，签字人为甲
        assert res["signer"] == "甲"
        assert res["new_evaluation"]["sampled_label"] == "正面"
        assert res["new_evaluation"]["sample_version"] == 2
        assert res["old_evaluation"]["status"] == "withdrawn_rerun"
        assert len(res["pending_rechecks"]) == 2
        assert any("补评" in item for item in res["待复查项"])

        # 两种处置的签字人与待复查项确实不同：在另一条同构并发上取“附更正”方案
        _, _, attach_eid, _ = self._setup_race(triage_db, text="签字人对比用的另一条客诉文本内容")
        attach_res = client.post(f"/api/triage/evaluations/{attach_eid}/disposition",
                                 json={"choice": "attach"}).json()
        assert attach_res["signer"] == "乙"
        assert attach_res["signer"] != res["signer"]
        assert attach_res["待复查项"] != res["待复查项"]

        # 新补评的当前版本回调可以正常确认
        new_id = res["new_evaluation"]["id"]
        cb = client.post(f"/api/triage/evaluations/{new_id}/callback",
                         json={"label": "正面", "base_version": 2}).json()
        assert cb["accepted"] is True


class TestPreserveExistingSamples:
    def test_existing_reviewed_samples_kept_and_used(self, triage_db):
        # 直接向既有反馈库写入一条“历史已复核样本”
        db = sqlite3.connect(str(triage_db))
        db.row_factory = sqlite3.Row
        db.execute(
            "CREATE TABLE IF NOT EXISTS feedback ("
            "id INTEGER PRIMARY KEY, text TEXT NOT NULL, suggested TEXT, score REAL,"
            " example TEXT, reviewed TEXT, confidence_correction REAL)"
        )
        db.execute(
            "INSERT INTO feedback(id,text,suggested,score,reviewed,confidence_correction)"
            " VALUES(1001,?,?,?,?,?)",
            ("历史已复核的正面样本：老产品口碑稳定用户长期信赖", "正面", 0.9, "正面", 0.99),
        )
        db.commit()
        db.close()

        # 新业务操作不影响既有样本
        item = predict("一条全新的待复核文本内容用于验证保留逻辑")
        review(item["id"], "负面", reviewer="新经办人")
        samples = client.get("/api/triage/training/samples").json()
        old = [e for e in samples["evidence"] if e["feedback_id"] == 1001]
        assert len(old) == 1 and old[0]["label"] == "正面"
        # 相同历史文本预测仍采用既有已复核标签
        old_pred = predict("历史已复核的正面样本：老产品口碑稳定用户长期信赖")
        assert old_pred["suggested"] == "正面"
        # 旧行未被任何新流程覆盖
        check = client.get("/api/triage/feedback/1001/conflict").json()
        assert check["current"]["label"] == "正面"
        assert check["conflict"] is None
