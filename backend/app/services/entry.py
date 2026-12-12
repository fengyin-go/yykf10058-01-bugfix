"""日志条目领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：entry(日志条目) → filter(过滤器链匹配) → claim(转发租约) → receipt(转发回执)。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class EntryService(BaseModuleService):
    MODULE = "entry"
    ENTITY = "日志条目"
    OPERATION_TERM = "登记条目"
    ACTION_HOLD = None
    LIST_FIELDS = ["时间戳", "日志级别", "消息摘要", "来源标识", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["时间戳", "日志级别", "消息摘要"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记条目": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def pipeline_snapshot(self, entry_id: int, source_ref: str | None = None) -> dict[str, Any]:
        """返回一个日志条目的全管道快照。

        可按来源过滤租约/回执，避免其它来源的同号日志混入；并按目标汇总
        租约与签收回执，供采集端核对收件方实际签收情况。
        """
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return {"entry_id": entry_id, "found": False}
        entry_ref = str(entry_id)
        effective_source = source_ref if source_ref is not None else entry.get("来源标识", "")

        def same_source(row: dict[str, Any]) -> bool:
            # 历史数据可能没有来源字段；显式指定来源时只看该来源。
            if source_ref is None:
                return True
            return str(row.get("来源标识", "")) == str(source_ref)

        claims = [
            r for r in store.rows("claim")
            if str(r.get("条目编号")) == entry_ref and same_source(r)
        ]
        receipts = [
            r for r in store.rows("receipt")
            if str(r.get("条目编号")) == entry_ref and same_source(r)
        ]
        retries = [r for r in store.rows("retry") if str(r.get("条目编号")) == entry_ref]
        quarantines = [r for r in store.rows("quarantine") if str(r.get("条目编号")) == entry_ref]

        destinations: dict[str, dict[str, Any]] = {}
        for lease in sorted(claims, key=lambda r: int(r.get("id", 0))):
            dest = str(lease.get("目标名称"))
            bucket = destinations.setdefault(dest, {
                "destination": dest,
                "leases": [],
                "signed": False,
                "receipt": None,
                "delivery_count": 0,
            })
            bucket["leases"].append(lease)
            if not lease.get("回执编号"):
                bucket["delivery_count"] += 1
        for receipt in sorted(receipts, key=lambda r: int(r.get("id", 0))):
            dest = str(receipt.get("目标名称"))
            bucket = destinations.setdefault(dest, {
                "destination": dest,
                "leases": [],
                "signed": False,
                "receipt": None,
                "delivery_count": 0,
            })
            if receipt.get("发送状态") == "success":
                # 成功签收幂等，只保留第一条（原始签收编号不变）。
                if not bucket["signed"]:
                    bucket["signed"] = True
                    bucket["receipt"] = receipt
            else:
                bucket["delivery_count"] += 1

        confirmation = None
        if effective_source:
            from app.services.cursor import CursorService
            confirmation = CursorService().entry_confirmation(str(effective_source), entry_ref)

        return {
            "entry": entry,
            "source": effective_source,
            "filter_matched": bool(claims),
            "claim_count": len(claims),
            "receipt_count": len(receipts),
            "retry_count": len(retries),
            "quarantine_count": len(quarantines),
            "claims": claims,
            "receipts": receipts,
            "quarantines": quarantines,
            "destinations": list(destinations.values()),
            "confirmation": confirmation,
            "found": True,
        }
