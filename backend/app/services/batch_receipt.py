"""批量逐项回执的持久化与幂等边界。

回执落在主库（``store.path``）的独立表 ``batch_receipts`` 中：

* 原始批次条目以 ``item_key = 批次编号|数据集编号`` 唯一，
  两台车间主机并发续送同一吃件（如 LAB-7403）时，只有一个请求能插入
  受理占位，另一个请求凭同一回执号找回原任务，绝不重复开验；
* 退件条目直接以终态 ``退件`` 落库，并生成可用于单独补正的 ``退件号``；
* 补正回执是独立行，以 ``corr_key = CORR:<原退件号>`` 保证补正本身幂等，
  并通过 ``original_receipt_no`` 链回旧退件。

这里只负责存取与并发约束；业务编排见 ``app.services.batch_flow``。
"""
from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any

from app.store import store


class BatchFlowError(Exception):
    """批量回执业务错误，路由层映射为对应的 HTTP 状态。"""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


RECEIPT_TABLE = "batch_receipts"

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {RECEIPT_TABLE} (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    receipt_no TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL DEFAULT 'item',
    batch_no TEXT NOT NULL,
    dataset_ref TEXT NOT NULL,
    item_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    accepted INTEGER NOT NULL DEFAULT 0,
    ruleset_ref TEXT,
    ruleset_id INTEGER,
    node TEXT,
    task_id INTEGER,
    rejection_no TEXT,
    reason TEXT,
    original_receipt_no TEXT,
    corr_key TEXT UNIQUE,
    payload TEXT NOT NULL DEFAULT '{{}}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
)
"""


def now_text() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def item_key(batch_no: str, dataset_ref: str) -> str:
    return f"{batch_no.strip()}|{dataset_ref.strip()}"


def receipt_no_for(batch_no: str, dataset_ref: str) -> str:
    """受理回执号：同批次同吃件永远稳定，供续送时凭号找回。"""
    return f"RCPT-{batch_no.strip()}-{dataset_ref.strip()}"


def rejection_no_for(batch_no: str, dataset_ref: str) -> str:
    """退件号：退件条目同时把它作为回执号，登记员凭它发起单独补正。"""
    return f"TJ-{batch_no.strip()}-{dataset_ref.strip()}"


def correction_no_for(old_rejection_no: str) -> str:
    return f"BZ-{old_rejection_no.strip()}"


class BatchReceiptRepository:
    """``batch_receipts`` 表的短事务存取；每个方法独立连接，避免跨模块写事务嵌套。"""

    def __init__(self) -> None:
        self._ensure_table()

    def _connect(self) -> sqlite3.Connection:
        path: Path = store.path
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, timeout=15)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=15000")
        # 每个连接都幂等建表：测试或运维中途切换 WORKBENCH_DB 后也能直接工作。
        conn.execute(CREATE_TABLE_SQL)
        return conn

    def _ensure_table(self) -> None:
        with self._connect() as conn:
            conn.execute(CREATE_TABLE_SQL)

    @staticmethod
    def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    def insert_claim(
        self,
        *,
        receipt_no: str,
        kind: str,
        batch_no: str,
        dataset_ref: str,
        key: str,
        status: str,
        accepted: bool,
        ruleset_ref: str | None,
        ruleset_id: int | None,
        node: str | None,
        task_id: int | None = None,
        rejection_no: str | None = None,
        reason: str | None = None,
        original_receipt_no: str | None = None,
        corr_key: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """插入一条回执占位/终态记录。

        所有唯一约束冲突都走 ``DO NOTHING``：并发的第二个请求得到已存在的
        同键行，``created=False``，由调用方走回放路径。
        """
        ts = now_text()
        encoded = json.dumps(payload or {}, ensure_ascii=False)
        with self._connect() as conn:
            cursor = conn.execute(
                f"""
                INSERT INTO {RECEIPT_TABLE} (
                    receipt_no, kind, batch_no, dataset_ref, item_key, status,
                    accepted, ruleset_ref, ruleset_id, node, task_id,
                    rejection_no, reason, original_receipt_no, corr_key,
                    payload, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT DO NOTHING
                """,
                (
                    receipt_no, kind, batch_no, dataset_ref, key, status,
                    1 if accepted else 0, ruleset_ref, ruleset_id, node, task_id,
                    rejection_no, reason, original_receipt_no, corr_key,
                    encoded, ts, ts,
                ),
            )
            created = cursor.rowcount == 1
            row = conn.execute(
                f"SELECT * FROM {RECEIPT_TABLE} WHERE receipt_no=?", (receipt_no,)
            ).fetchone()
            return self._row_to_dict(row), created  # type: ignore[return-value]

    def get_by_item_key(self, batch_no: str, dataset_ref: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT * FROM {RECEIPT_TABLE} WHERE item_key=?",
                (item_key(batch_no, dataset_ref),),
            ).fetchone()
            return self._row_to_dict(row)

    def get_by_receipt_no(self, no: str) -> dict[str, Any] | None:
        """按回执号 / 退件号 / 数字主键查找任意回执（含补正回执）。"""
        no = str(no or "").strip()
        if not no:
            return None
        with self._connect() as conn:
            row = conn.execute(
                f"""
                SELECT * FROM {RECEIPT_TABLE}
                WHERE receipt_no=? OR rejection_no=? OR CAST(id AS TEXT)=?
                ORDER BY id LIMIT 1
                """,
                (no, no, no),
            ).fetchone()
            return self._row_to_dict(row)

    def get_by_id(self, receipt_id: int) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                f"SELECT * FROM {RECEIPT_TABLE} WHERE id=?", (receipt_id,)
            ).fetchone()
            return self._row_to_dict(row)

    def get_correction(self, original_receipt_no: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                f"""
                SELECT * FROM {RECEIPT_TABLE}
                WHERE kind='correction' AND original_receipt_no=?
                ORDER BY id LIMIT 1
                """,
                (original_receipt_no,),
            ).fetchone()
            return self._row_to_dict(row)

    def list_by_batch(self, batch_no: str) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM {RECEIPT_TABLE} WHERE batch_no=? ORDER BY id",
                (str(batch_no).strip(),),
            ).fetchall()
            return [dict(row) for row in rows]

    def list_all(self, limit: int = 1000) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM {RECEIPT_TABLE} ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [dict(row) for row in rows]

    def finalize(
        self,
        receipt_id: int,
        *,
        status: str,
        accepted: bool,
        task_id: int | None,
        payload: dict[str, Any],
        reason: str | None = None,
    ) -> dict[str, Any] | None:
        """管道执行结束后把占位回执落成终态（受理 / 受理失败）。"""
        with self._connect() as conn:
            conn.execute(
                f"""
                UPDATE {RECEIPT_TABLE}
                SET status=?, accepted=?, task_id=?, reason=?, payload=?, updated_at=?
                WHERE id=?
                """,
                (
                    status, 1 if accepted else 0, task_id, reason,
                    json.dumps(payload, ensure_ascii=False), now_text(), receipt_id,
                ),
            )
            row = conn.execute(
                f"SELECT * FROM {RECEIPT_TABLE} WHERE id=?", (receipt_id,)
            ).fetchone()
            return self._row_to_dict(row)


# 进程内单例；表结构在首次写入时也会幂等创建，兼容测试中途切换 WORKBENCH_DB。
receipt_repo = BatchReceiptRepository()
