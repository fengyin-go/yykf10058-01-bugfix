"""转发租约领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：claim(转发租约) → 获取转发执行权。

租约按「来源 + 条目 + 目标」幂等发放：
- 已经有成功回执（收件方已签收）的目标不再发放新租约；
- 已存在未到期且未结案的租约时直接复用，保证多个采集节点断线续办不会重复投递；
- 每条租约带一次性 token，回执确认必须携带有效 token；
- 发送失败或租约到期后才允许重新领取，新领取生成新租约而不覆盖旧租约。
"""
from __future__ import annotations

import time
from typing import Any
from uuid import uuid4

from app.services.base import BaseModuleService
from app.store import store


def _same_key(row: dict[str, Any], source_ref: str, entry_ref: str, destination: str) -> bool:
    return (
        str(row.get("来源标识", "")) == str(source_ref)
        and str(row.get("条目编号")) == str(entry_ref)
        and str(row.get("目标名称")) == str(destination)
    )


class ClaimService(BaseModuleService):
    MODULE = "claim"
    ENTITY = "转发租约"
    OPERATION_TERM = "确认租约"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "来源标识", "条目编号", "目标名称", "领取时刻", "到期时刻",
        "登记编号", "负责人", "生效版本", "附注",
    ]
    REQUIRED_FIELDS = ["条目编号", "目标名称", "领取时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"确认租约": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    @staticmethod
    def _now() -> int:
        return int(time.time())

    def find_leases(
        self, source_ref: str, entry_ref: str, destination: str | None = None
    ) -> list[dict[str, Any]]:
        """返回某来源某条目（可限定目标）的全部租约，按 id 升序。"""
        rows = [
            r for r in store.rows(self.MODULE)
            if str(r.get("来源标识", "")) == str(source_ref)
            and str(r.get("条目编号")) == str(entry_ref)
            and (destination is None or str(r.get("目标名称")) == str(destination))
        ]
        return sorted(rows, key=lambda r: int(r.get("id", 0)))

    def active_lease(
        self, source_ref: str, entry_ref: str, destination: str
    ) -> dict[str, Any] | None:
        """返回仍可用于投递的租约：未结案（无回执关联、未被失败结案）且未到期。"""
        now = self._now()
        for lease in self.find_leases(source_ref, entry_ref, destination):
            if lease.get("回执编号") or lease.get("status") == "已撤回":
                continue
            try:
                expires = int(lease.get("到期时刻", 0) or 0)
            except (TypeError, ValueError):
                expires = 0
            if expires > now:
                return lease
        return None

    def acquire_forward_lease(
        self,
        entry_ref: str,
        destination: str,
        ttl_seconds: int = 300,
        source_ref: str = "",
        worker: str = "pipeline",
    ) -> dict[str, Any]:
        """为「来源+条目+目标」幂等分配转发租约。

        返回 {"ok", "lease", "reused", "already_signed"}。
        已签收的目标不再发租约；有效租约直接复用；否则新建一条租约。
        """
        now = self._now()
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)

            # 已有关联成功回执：收件方实际已签收，禁止再次投递。
            # 直接以回执模块为准（单一事实来源），失败回执不算签收、允许重新领取。
            from app.services.receipt import ReceiptService
            signed_receipt = ReceiptService().success_receipt(source_ref, entry_ref, destination)
            if signed_receipt is not None:
                signed_lease = next(
                    (lease for lease in rows
                     if _same_key(lease, source_ref, entry_ref, destination)
                     and lease.get("回执编号")),
                    None,
                )
                return {
                    "ok": True,
                    "lease": signed_lease,
                    "receipt": signed_receipt,
                    "reused": True,
                    "already_signed": True,
                }

            # 复用未到期、未结案的租约（并发续办/重试场景）。
            active = self.active_lease(source_ref, entry_ref, destination)
            if active is not None:
                return {"ok": True, "lease": active, "reused": True, "already_signed": False}

            lease = {
                "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                "来源标识": str(source_ref),
                "条目编号": str(entry_ref),
                "目标名称": destination,
                "领取时刻": str(now),
                "到期时刻": str(now + ttl_seconds),
                "登记编号": f"FWD-{source_ref}-{entry_ref}-{destination}",
                "负责人": worker or destination,
                "生效版本": "1.0",
                "附注": "管道自动转发",
                "token": uuid4().hex,
                "回执编号": "",
                "status": "已确认",
                "pending": False,
                "abnormal": False,
            }
            rows.append(lease)
            return {"ok": True, "lease": lease, "reused": False, "already_signed": False}

    def _settle_lease_in_tx(
        self, lease_id: int, receipt_no: str, *, failed: bool
    ) -> dict[str, Any] | None:
        """在已打开的写事务内结案租约。"""
        entry = store.find(self.MODULE, lease_id)
        if entry is None:
            return None
        entry["回执编号"] = str(receipt_no)
        if failed:
            entry["status"] = "已撤回"
            entry["abnormal"] = True
        return entry

    def settle_lease(
        self, lease_id: int, receipt_no: str, *, failed: bool
    ) -> dict[str, Any] | None:
        """把回执关联回租约，结束本轮租约（成功或失败都结案，失败后可重新领取）。"""
        with store.edit(self.MODULE):
            return self._settle_lease_in_tx(lease_id, receipt_no, failed=failed)

    def release_lease(self, claim_id: int) -> dict[str, Any]:
        """释放转发租约。"""
        with store.edit(self.MODULE):
            entry = store.find(self.MODULE, claim_id)
            if entry is None:
                return {"ok": False, "message": f"租约 {claim_id} 不存在"}
            entry["status"] = "已撤回"
            return {"ok": True, "message": "租约已释放"}
