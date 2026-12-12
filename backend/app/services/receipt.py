"""转发回执领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：receipt(转发回执) ← 转发完成后记录发送状态。

回执按「来源 + 条目 + 目标」记录收件方真实签收：
- 成功签收每个目标只保留一条，重复确认返回原记录（原始签收编号不变）；
- 发送失败可保留多条失败记录用于重试审计，但不会算作签收；
- 只认可同一来源的记录，其它来源的同号条目不能填补本来源的缺口。
"""
from __future__ import annotations

import time
from typing import Any

from app.services.base import BaseModuleService
from app.services.claim import ClaimService
from app.store import store


def _same_key(row: dict[str, Any], source_ref: str, entry_ref: str, destination: str) -> bool:
    return (
        str(row.get("来源标识", "")) == str(source_ref)
        and str(row.get("条目编号")) == str(entry_ref)
        and str(row.get("目标名称")) == str(destination)
    )


class ReceiptService(BaseModuleService):
    MODULE = "receipt"
    ENTITY = "转发回执"
    OPERATION_TERM = "签收回执"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "来源标识", "条目编号", "目标名称", "发送状态", "回执时刻",
        "登记编号", "负责人", "生效版本", "附注",
    ]
    REQUIRED_FIELDS = ["条目编号", "目标名称", "发送状态"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"签收回执": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    @staticmethod
    def _now() -> int:
        return int(time.time())

    def find_receipts(
        self, source_ref: str, entry_ref: str, destination: str | None = None
    ) -> list[dict[str, Any]]:
        """返回某来源某条目（可限定目标）的全部回执，按 id 升序。"""
        rows = [
            r for r in store.rows(self.MODULE)
            if str(r.get("来源标识", "")) == str(source_ref)
            and str(r.get("条目编号")) == str(entry_ref)
            and (destination is None or str(r.get("目标名称")) == str(destination))
        ]
        return sorted(rows, key=lambda r: int(r.get("id", 0)))

    def success_receipt(
        self, source_ref: str, entry_ref: str, destination: str
    ) -> dict[str, Any] | None:
        """返回该目标已落库的成功签收（没有则 None）。"""
        return next(
            (
                r for r in self.find_receipts(source_ref, entry_ref, destination)
                if r.get("发送状态") == "success"
            ),
            None,
        )

    def is_signed(self, source_ref: str, entry_ref: str, destination: str) -> bool:
        return self.success_receipt(source_ref, entry_ref, destination) is not None

    def _insert_receipt(
        self,
        entry_ref: str,
        destination: str,
        status: str,
        source_ref: str,
        worker: str,
    ) -> dict[str, Any]:
        """在当前写事务内写入回执；成功签收幂等，返回记录与是否复用。"""
        now = self._now()
        rows = store.rows(self.MODULE)

        if status == "success":
            existing = self.success_receipt(source_ref, entry_ref, destination)
            if existing is not None:
                return {"ok": True, "receipt": existing, "reused": True}

        entry = {
            "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
            "来源标识": str(source_ref),
            "条目编号": str(entry_ref),
            "目标名称": destination,
            "发送状态": status,
            "回执时刻": str(now),
            "登记编号": f"RCPT-{source_ref}-{entry_ref}-{destination}",
            "负责人": worker,
            "生效版本": "1.0",
            "附注": "",
            "status": "已确认",
            "pending": False,
            "abnormal": status == "failed",
        }
        rows.append(entry)
        return {"ok": True, "receipt": entry, "reused": False}

    def record_receipt(
        self,
        entry_ref: str,
        destination: str,
        status: str,
        source_ref: str = "",
        worker: str = "pipeline",
    ) -> dict[str, Any]:
        """记录转发回执。成功签收幂等：同来源同条目同目标只保留一条成功记录。"""
        with store.edit(self.MODULE):
            return self._insert_receipt(entry_ref, destination, status, source_ref, worker)

    def acknowledge(
        self,
        source_ref: str,
        entry_ref: str,
        destination: str,
        token: str,
    ) -> dict[str, Any]:
        """采集端补回收件方签收证明时调用。

        必须持有该「来源+条目+目标」当前有效租约的 token；成功签收幂等，
        迟到/重复的回执不会产生第二条成功记录，原始签收编号保持不变。
        """
        claim_svc = ClaimService()
        with store.edit(self.MODULE):
            existing = self.success_receipt(source_ref, entry_ref, destination)
            if existing is not None:
                return {"ok": True, "receipt": existing, "reused": True, "already_signed": True}

            lease = claim_svc.active_lease(source_ref, entry_ref, destination)
            if lease is None:
                return {"ok": False, "message": "没有有效的转发租约，请先续办领取"}
            if lease.get("token") != token:
                return {"ok": False, "message": "租约 token 无效或已失效", "status": 409}

            result = self._insert_receipt(
                entry_ref, destination, "success",
                source_ref, lease.get("负责人") or destination,
            )
            receipt = result["receipt"]
            claim_svc._settle_lease_in_tx(int(lease["id"]), str(receipt["登记编号"]), failed=False)
            return {"ok": True, "receipt": receipt, "reused": False, "already_signed": False,
                    "lease_id": lease["id"]}
