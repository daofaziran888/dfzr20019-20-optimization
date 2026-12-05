"""待复算批次：归集批次的复算检索、转交核查与按桥段核查。

评估员按桥段、覆盖时段和实际用过的阈值版本找到应复算的归集批次；
选中后从异常检测接口再次提交核查，系统记录关联的待复算批次卡，
并在 anomaly_detect 模块生成独立的复算案，与原事件分别核对。

匹配口径：
- 冻结的送审批次只按成员读数真实用过的阈值版本匹配，换版后曾采用旧上限的成员仍可查；
- 桥段与时间交集必须追到批次成员快照中的实际读数，另一桥段的同名阈值不产生待复算结果；
- 同一批次同一旧窗口重复转交幂等，最多生成一个复算案；
- 复算案只含原窗口原桥段的成员，新一版新增的别段时段不并入。

待复算批次卡持久化在独立 SQLite 库（RECALC_DB，默认 runtime/recalc.sqlite3）。
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from app.store import store

router = APIRouter(prefix="/api/recalc", tags=["待复算"])

CASE_TYPE = "复算核查"
CARD_PREFIX = "RECALC"
RECHECK_PREFIX = "ANOM-RE"


class RecheckPayload(BaseModel):
    """从异常检测接口再次提交核查：选中批次原窗口，转交复算。"""

    批次编号: str = Field(min_length=1)
    桥段: str = Field(min_length=1)
    原窗口: str = Field(min_length=1)
    阈值版本: str = Field(min_length=1)
    评估员: str | None = None


class VerifyPayload(BaseModel):
    """异常检测接收待复算批次卡后，按桥段核查原读数是否仍适于本次评估。"""

    桥段: str = Field(min_length=1)
    核查人: str | None = None


@contextmanager
def database():
    """待复算批次卡的持久化连接；每次转交/核查都是一个事务。"""
    path = Path(os.environ.get("RECALC_DB", "runtime/recalc.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS recalc_cards (
                    id INTEGER PRIMARY KEY,
                    card_ref TEXT UNIQUE NOT NULL,
                    batch_ref TEXT NOT NULL,
                    batch_version INTEGER NOT NULL,
                    segment TEXT NOT NULL,
                    window TEXT NOT NULL,
                    threshold TEXT NOT NULL,
                    evaluator TEXT NOT NULL DEFAULT '',
                    members TEXT NOT NULL,
                    gaps TEXT NOT NULL,
                    origin_event TEXT,
                    recheck_event TEXT NOT NULL,
                    status TEXT NOT NULL,
                    verdict TEXT,
                    created REAL NOT NULL,
                    UNIQUE(batch_ref, segment, window, threshold)
                )
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _parse_moment(text: Any) -> datetime | None:
    try:
        return datetime.fromisoformat(str(text).strip())
    except (ValueError, TypeError):
        return None


def _parse_window(text: Any) -> tuple[datetime, datetime] | None:
    parts = str(text or "").split("/")
    if len(parts) != 2:
        return None
    start, end = _parse_moment(parts[0]), _parse_moment(parts[1])
    if start is None or end is None:
        return None
    return start, end


def _segments(text: Any) -> list[str]:
    return [
        token.strip()
        for token in str(text or "").replace("，", ",").split(",")
        if token.strip()
    ]


def _reading_index() -> dict[str, dict[str, Any]]:
    return {
        str(row.get("登记编号")): row
        for row in store.rows("raw_reading")
        if row.get("登记编号")
    }


def _sensor_segments() -> dict[str, str]:
    return {
        str(row.get("传感器编号")): str(row.get("安装桥段") or "")
        for row in store.rows("sensor")
        if row.get("传感器编号")
    }


def _current_segment(reading: dict[str, Any], sensors: dict[str, str]) -> str:
    segment = str(reading.get("所属桥段") or "").strip()
    if segment:
        return segment
    return sensors.get(str(reading.get("传感器编号") or ""), "")


def _members_of(
    batch: dict[str, Any],
    readings: dict[str, dict[str, Any]],
    sensors: dict[str, str],
) -> list[dict[str, Any]]:
    """批次成员快照逐条追到实际读数，并保留更正前后的可追溯信息。"""
    members = []
    for snap in batch.get("成员快照") or []:
        ref = str(snap.get("读数") or "")
        live = readings.get(ref)
        current = _current_segment(live, sensors) if live else ""
        trace = ""
        if live is not None:
            origin = str(live.get("原所属桥段") or "").strip()
            if origin and origin != current:
                trace = f"原所属桥段{origin}，新一版更正为{current}，原历史依据仍可追"
        members.append(
            {
                "读数": ref,
                "快照桥段": str(snap.get("桥段") or ""),
                "当前桥段": current,
                "阈值版本": str(snap.get("阈值版本") or ""),
                "采集时刻": str(snap.get("采集时刻") or ""),
                "读数状态": (live or {}).get("status", "已归档"),
                "可追溯": trace,
            }
        )
    return members


def search_batches(
    *,
    桥段: str | None = None,
    窗口起: str | None = None,
    窗口止: str | None = None,
    阈值版本: str | None = None,
    page: int = 1,
    size: int = 20,
) -> dict[str, Any]:
    """复算检索：按桥段、覆盖时段和实际用过的阈值版本筛选归集批次并分页。

    阈值版本只认成员读数真实用过的版本（成员快照留痕），不按当前生效方案，
    因此冻结的送审批次换版后仍能查到曾采用旧上限的成员；桥段与时间交集
    必须落到成员快照中的实际读数，另一桥段的同名阈值不产生结果。
    """
    readings = _reading_index()
    sensors = _sensor_segments()
    q_start = _parse_moment(窗口起) if 窗口起 else None
    q_end = _parse_moment(窗口止) if 窗口止 else None
    if 窗口起 and q_start is None:
        raise HTTPException(422, "窗口起不是可解析的时间")
    if 窗口止 and q_end is None:
        raise HTTPException(422, "窗口止不是可解析的时间")
    need_members = bool(桥段 or 阈值版本 or q_start or q_end)
    matched = []
    for row in store.rows("agg_batch"):
        if row.get("status") == "已撤回":
            continue
        if 桥段 and 桥段 not in _segments(row.get("覆盖桥段")):
            continue
        window = _parse_window(row.get("时间窗口"))
        if q_start or q_end:
            if window is None:
                continue
            if not (window[0] < (q_end or datetime.max) and window[1] > (q_start or datetime.min)):
                continue
        members = _members_of(row, readings, sensors)

        def hit(member: dict[str, Any]) -> bool:
            if 桥段 and member["快照桥段"] != 桥段:
                return False
            if 阈值版本 and member["阈值版本"] != 阈值版本:
                return False
            if q_start or q_end:
                moment = _parse_moment(member["采集时刻"])
                if moment is None:
                    return False
                lo = q_start or datetime.min
                hi = q_end or datetime.max
                if window:
                    lo, hi = max(lo, window[0]), min(hi, window[1])
                if not (lo <= moment <= hi):
                    return False
            return True

        chosen = [m for m in members if hit(m)] if need_members else members
        if need_members and not chosen:
            continue
        matched.append(
            {
                "id": row.get("id"),
                "登记编号": row.get("登记编号"),
                "覆盖桥段": row.get("覆盖桥段"),
                "时间窗口": row.get("时间窗口"),
                "批次状态": row.get("批次状态"),
                "生效版本": row.get("生效版本"),
                "status": row.get("status"),
                "冻结": bool(row.get("冻结")),
                "送审": bool(row.get("送审")),
                "批次版本": int(row.get("批次版本") or 0),
                "成员": chosen,
            }
        )
    matched.sort(key=lambda item: (str(item["登记编号"]), item["批次版本"], item["id"]))
    total = len(matched)
    start = (page - 1) * size
    return {"items": matched[start:start + size], "total": total, "page": page, "size": size}


def _origin_event(batch_ref: str, window: str) -> str | None:
    """原事件：同批次同窗口、非复算案的异常事件，优先已确认。"""
    candidates = [
        row
        for row in store.rows("anomaly_detect")
        if str(row.get("批次编号") or "") == batch_ref
        and str(row.get("发生时段") or "") == window
        and row.get("异常类型") != CASE_TYPE
        and row.get("status") != "已撤回"
    ]
    candidates.sort(key=lambda row: (row.get("status") != "已确认", row.get("id", 0)))
    return (candidates[0].get("登记编号") or None) if candidates else None


def _create_recheck_event(
    payload: RecheckPayload, card_ref: str, origin_ref: str | None
) -> str:
    """在 anomaly_detect 模块登记复算案，与原事件分开核对。"""
    with store.edit("anomaly_detect"):
        rows = store.rows("anomaly_detect")
        next_id = max((int(row.get("id", 0)) for row in rows), default=0) + 1
        seq = sum(
            1
            for row in rows
            if str(row.get("登记编号") or "").startswith(RECHECK_PREFIX)
        ) + 1
        entry = {
            "id": next_id,
            "status": "待确认",
            "pending": True,
            "abnormal": False,
            "批次编号": payload.批次编号,
            "异常类型": CASE_TYPE,
            "偏离阈值": payload.阈值版本,
            "发生时段": payload.原窗口,
            "登记编号": f"{RECHECK_PREFIX}-{seq:04d}",
            "负责人": payload.评估员 or "",
            "生效版本": payload.阈值版本,
            "备注说明": f"待复算批次卡{card_ref}；原事件{origin_ref or '无'}",
            "复算卡号": card_ref,
            "原事件编号": origin_ref,
            "复算桥段": payload.桥段,
        }
        rows.append(entry)
        return str(entry["登记编号"])


def _public_card(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "登记编号": row["card_ref"],
        "批次编号": row["batch_ref"],
        "批次版本": row["batch_version"],
        "复算桥段": row["segment"],
        "原窗口": row["window"],
        "阈值版本": row["threshold"],
        "评估员": row["evaluator"],
        "成员": json.loads(row["members"]),
        "缺项": json.loads(row["gaps"]),
        "原事件编号": row["origin_event"],
        "复算事件编号": row["recheck_event"],
        "状态": row["status"],
        "核查结论": json.loads(row["verdict"]) if row["verdict"] else None,
    }


def transfer_recheck(payload: RecheckPayload) -> dict[str, Any]:
    """转交复算：为选中的批次原窗口记录待复算批次卡并生成复算案。

    同一批次同一旧窗口同一阈值版本重复转交幂等，最多一个复算案；
    成员只取该批次该版本快照中原桥段、真实用过该阈值版本的读数，
    新一版新增的别段时段不并入。
    """
    batches = [
        row
        for row in store.rows("agg_batch")
        if str(row.get("登记编号") or "") == payload.批次编号
        and payload.桥段 in _segments(row.get("覆盖桥段"))
        and str(row.get("时间窗口") or "") == payload.原窗口
        and row.get("status") != "已撤回"
    ]
    if not batches:
        raise HTTPException(404, "未找到匹配的归集批次原窗口")
    batches.sort(key=lambda row: (not row.get("冻结"), int(row.get("批次版本") or 0)))
    batch = batches[0]
    readings = _reading_index()
    sensors = _sensor_segments()
    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM recalc_cards WHERE batch_ref=? AND segment=? AND window=? AND threshold=?",
            (payload.批次编号, payload.桥段, payload.原窗口, payload.阈值版本),
        ).fetchone()
        if existing is not None:
            return {"已存在": True, "复算案": _public_card(existing)}
        members: list[dict[str, Any]] = []
        gaps: list[dict[str, Any]] = []
        for member in _members_of(batch, readings, sensors):
            if member["快照桥段"] != payload.桥段:
                continue
            if member["阈值版本"] != payload.阈值版本:
                continue
            live = readings.get(member["读数"])
            entry = {
                **member,
                "原依据": {
                    "快照桥段": member["快照桥段"],
                    "阈值版本": member["阈值版本"],
                    "采集时刻": member["采集时刻"],
                },
                "随原申请待确认": False,
            }
            if live is None:
                entry["核查角色"] = "缺项"
                gaps.append(entry)
            elif member["当前桥段"] != payload.桥段:
                # 新一版已更正出本段：保留原历史依据，作为缺项进入复算案。
                entry["核查角色"] = "历史成员"
                gaps.append(entry)
            else:
                entry["核查角色"] = "可补核成员"
                if live.get("status") != "已确认":
                    entry["随原申请待确认"] = True
            members.append(entry)
        if not members:
            raise HTTPException(422, "该窗口在此桥段下没有真实用过该阈值版本的成员")
        origin_ref = _origin_event(payload.批次编号, payload.原窗口)
        next_id = conn.execute(
            "SELECT COALESCE(MAX(id), 0) + 1 FROM recalc_cards"
        ).fetchone()[0]
        card_ref = f"{CARD_PREFIX}-{next_id:04d}"
        recheck_ref = _create_recheck_event(payload, card_ref, origin_ref)
        conn.execute(
            """
            INSERT INTO recalc_cards (
                id, card_ref, batch_ref, batch_version, segment, window, threshold,
                evaluator, members, gaps, origin_event, recheck_event, status, created
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                next_id,
                card_ref,
                payload.批次编号,
                int(batch.get("批次版本") or 0),
                payload.桥段,
                payload.原窗口,
                payload.阈值版本,
                payload.评估员 or "",
                json.dumps(members, ensure_ascii=False),
                json.dumps(gaps, ensure_ascii=False),
                origin_ref,
                recheck_ref,
                "待核查",
                time.time(),
            ),
        )
        row = conn.execute(
            "SELECT * FROM recalc_cards WHERE card_ref=?", (card_ref,)
        ).fetchone()
        return {"已存在": False, "复算案": _public_card(row)}


def list_cards(
    *, 状态: str | None = None, page: int = 1, size: int = 20
) -> dict[str, Any]:
    """待复算批次卡列表，异常检测接口按此接收。"""
    with database() as conn:
        if 状态:
            total = conn.execute(
                "SELECT COUNT(*) FROM recalc_cards WHERE status=?", (状态,)
            ).fetchone()[0]
            rows = conn.execute(
                "SELECT * FROM recalc_cards WHERE status=? ORDER BY id LIMIT ? OFFSET ?",
                (状态, size, (page - 1) * size),
            ).fetchall()
        else:
            total = conn.execute("SELECT COUNT(*) FROM recalc_cards").fetchone()[0]
            rows = conn.execute(
                "SELECT * FROM recalc_cards ORDER BY id LIMIT ? OFFSET ?",
                (size, (page - 1) * size),
            ).fetchall()
    return {
        "items": [_public_card(row) for row in rows],
        "total": total,
        "page": page,
        "size": size,
    }


def get_card(card_id: int) -> dict[str, Any] | None:
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM recalc_cards WHERE id=?", (card_id,)
        ).fetchone()
    return _public_card(row) if row is not None else None


def _annotate_recheck_event(recheck_ref: str, conclusions: list[dict[str, Any]]) -> None:
    usable = sum(1 for item in conclusions if item["结论"] == "适用")
    summary = f"按桥段核查：适用{usable}项，缺项或迁出{len(conclusions) - usable}项"
    with store.edit("anomaly_detect"):
        for row in store.rows("anomaly_detect"):
            if row.get("登记编号") == recheck_ref:
                row["备注说明"] = f"{row.get('备注说明', '')}；{summary}"


def verify_card(card_id: int, payload: VerifyPayload) -> dict[str, Any]:
    """按桥段核查卡内原读数是否仍适于这次新的评估。

    已迁出本段的读数判定不适用，但其原历史依据保留在结论中仍可追；
    核查结论写回批次卡并标注到复算案，原事件保持不动。
    """
    readings = _reading_index()
    sensors = _sensor_segments()
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM recalc_cards WHERE id=?", (card_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "待复算批次卡不存在")
        members = json.loads(row["members"])
        conclusions = []
        for member in members:
            live = readings.get(member["读数"])
            if live is None:
                result = "读数缺失"
            else:
                current = _current_segment(live, sensors)
                if current != payload.桥段:
                    result = f"不适用：已迁出{current or '未知桥段'}，原历史依据仍可追"
                elif live.get("status") == "已确认":
                    result = "适用"
                else:
                    result = "随原申请待确认"
            conclusions.append(
                {
                    "读数": member["读数"],
                    "核查角色": member["核查角色"],
                    "结论": result,
                    "原依据": member["原依据"],
                }
            )
        verdict = {
            "核查桥段": payload.桥段,
            "核查人": payload.核查人 or "",
            "核查时刻": datetime.now().isoformat(timespec="seconds"),
            "结论": conclusions,
        }
        conn.execute(
            "UPDATE recalc_cards SET status='已核查', verdict=? WHERE id=?",
            (json.dumps(verdict, ensure_ascii=False), card_id),
        )
        _annotate_recheck_event(row["recheck_event"], conclusions)
        updated = conn.execute(
            "SELECT * FROM recalc_cards WHERE id=?", (card_id,)
        ).fetchone()
        return _public_card(updated)


@router.get("/batches")
def search(
    桥段: str | None = Query(default=None),
    窗口起: str | None = Query(default=None),
    窗口止: str | None = Query(default=None),
    阈值版本: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> dict[str, Any]:
    """复算检索：按桥段、覆盖时段和实际用过的阈值版本查找应复算的归集批次。"""
    return search_batches(桥段=桥段, 窗口起=窗口起, 窗口止=窗口止, 阈值版本=阈值版本,
                          page=page, size=size)


@router.post("/recheck")
def recheck(payload: RecheckPayload) -> dict[str, Any]:
    """从异常检测接口再次提交核查：记录关联的待复算批次卡并生成复算案。"""
    return transfer_recheck(payload)


@router.get("/cards")
def cards(
    状态: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> dict[str, Any]:
    """待复算批次卡列表，异常检测接口按此接收。"""
    return list_cards(状态=状态, page=page, size=size)


@router.get("/cards/{card_id}")
def card(card_id: int) -> dict[str, Any]:
    found = get_card(card_id)
    if found is None:
        raise HTTPException(404, "待复算批次卡不存在")
    return found


@router.post("/cards/{card_id}/verify")
def verify(card_id: int, payload: VerifyPayload) -> dict[str, Any]:
    """按桥段核查卡内原读数是否仍适于这次新的评估。"""
    return verify_card(card_id, payload)
