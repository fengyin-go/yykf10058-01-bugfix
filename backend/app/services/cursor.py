"""消费进度领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：cursor(消费进度) 跟踪位点。

位点语义为「连续确认位点」：只有当一个条目的全部路由目标都有成功签收回执时，
该条目才算确认；位点只能停在从起点开始连续确认的最后一个条目上。
- 中间条目（如 42）缺任一目标确认时，位点停在前一条（41），后续条目（43）的
  签收继续保留，但不会把位点顶过去；
- 缺口补齐后位点自动连续推进（42 补齐后直接返回 43）；
- 位点只依据本来源的回执计算，不会被其它来源的同号日志填补，也不会回退。
"""
from __future__ import annotations

import time
from typing import Any

from app.services.base import BaseModuleService
from app.services.receipt import ReceiptService
from app.services.route import RouteService
from app.store import store


class CursorService(BaseModuleService):
    MODULE = "cursor"
    ENTITY = "消费进度"
    OPERATION_TERM = "登记进度"
    ACTION_HOLD = None
    LIST_FIELDS = ["来源标识", "最后条目", "消费时刻", "位点偏移", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["来源标识", "最后条目", "消费时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记进度": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    @staticmethod
    def _now() -> int:
        return int(time.time())

    def _expected_destinations(self, source_ref: str) -> list[str]:
        names: list[str] = []
        for routed in RouteService().resolve_destinations(source_ref):
            name = routed.get("destination", {}).get("目标名称", "")
            if name and name not in names:
                names.append(name)
        return names

    def entry_confirmation(self, source_ref: str, entry_ref: str) -> dict[str, Any]:
        """返回单个条目按目标拆分的签收核对结果。"""
        receipt_svc = ReceiptService()
        expected = self._expected_destinations(source_ref)
        receipts = receipt_svc.find_receipts(source_ref, entry_ref)
        by_destination: dict[str, dict[str, Any]] = {}
        for receipt in receipts:
            dest = str(receipt.get("目标名称"))
            # 每个目标只暴露成功签收；失败记录保留在回执模块供审计。
            if receipt.get("发送状态") == "success" and dest not in by_destination:
                by_destination[dest] = receipt
        destinations = []
        for name in expected:
            receipt = by_destination.get(name)
            destinations.append({
                "destination": name,
                "signed": receipt is not None,
                "receipt_no": receipt.get("登记编号") if receipt else None,
                "receipt_id": receipt.get("id") if receipt else None,
                "receipt_time": receipt.get("回执时刻") if receipt else None,
            })
        # 没有路由配置时，条目无法被任何目标确认，按未确认处理。
        confirmed = bool(expected) and all(item["signed"] for item in destinations)
        return {
            "source": source_ref,
            "entry_ref": str(entry_ref),
            "confirmed": confirmed,
            "destinations": destinations,
        }

    def _entry_refs_for_source(self, source_ref: str) -> list[str]:
        refs = [
            str(r.get("id"))
            for r in store.rows("entry")
            if str(r.get("来源标识", "")) == str(source_ref)
        ]
        return sorted(refs, key=lambda value: int(value))

    def continuous_position(self, source_ref: str) -> dict[str, Any]:
        """依据回执重算连续确认位点。

        只遍历属于该来源的条目：返回连续确认的最后条目（无任何确认时为 None）、
        已确认但不连续的条目、以及尚未确认的条目，供采集端核对收件方实际签了哪几条。
        """
        refs = self._entry_refs_for_source(source_ref)
        statuses = {ref: self.entry_confirmation(source_ref, ref) for ref in refs}

        confirmed_refs = [ref for ref in refs if statuses[ref]["confirmed"]]
        last_continuous: str | None = None
        for ref in refs:
            if statuses[ref]["confirmed"]:
                last_continuous = ref
            else:
                break

        pending = [
            {
                "entry_ref": ref,
                "missing": [
                    item["destination"]
                    for item in statuses[ref]["destinations"]
                    if not item["signed"]
                ],
                "destinations": statuses[ref]["destinations"],
            }
            for ref in refs
            if not statuses[ref]["confirmed"]
        ]
        return {
            "source": source_ref,
            "last_entry": last_continuous,
            "confirmed_entries": confirmed_refs,
            "pending_entries": pending,
        }

    def recompute_cursor(self, source_ref: str) -> dict[str, Any]:
        """重算并持久化某来源的连续确认位点（单调不回退）。"""
        position = self.continuous_position(source_ref)
        last_entry = position["last_entry"]
        now = str(self._now())

        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            existing = next(
                (c for c in rows if str(c.get("来源标识")) == str(source_ref)), None
            )
            offset = int(last_entry) if last_entry is not None else 0

            if existing:
                previous = existing.get("最后条目")
                # 位点单调：重算结果不应小于已持久化的连续位点。
                if last_entry is None and previous not in (None, ""):
                    last_entry = previous
                    offset = int(previous)
                existing["最后条目"] = last_entry
                existing["消费时刻"] = now
                existing["位点偏移"] = str(offset)
                cursor = existing
            else:
                cursor = {
                    "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                    "来源标识": source_ref,
                    "最后条目": last_entry,
                    "消费时刻": now,
                    "位点偏移": str(offset),
                    "登记编号": f"CURSOR-{source_ref}",
                    "负责人": "pipeline",
                    "生效版本": "1.0",
                    "附注": "连续确认位点",
                    "status": "已确认",
                    "pending": False,
                    "abnormal": False,
                }
                rows.append(cursor)
        return {"ok": True, "cursor": cursor, "position": position}

    def advance_cursor(self, source_ref: str, last_entry: str | None = None, offset: int = 0) -> dict[str, Any]:
        """推进消费位点：实际按回执重算连续确认位点，入参仅保留接口兼容。"""
        return self.recompute_cursor(source_ref)

    def get_cursor(self, source_ref: str) -> dict[str, Any]:
        """获取当前消费位点及逐目标签收核对信息。"""
        position = self.continuous_position(source_ref)
        entry = next(
            (c for c in store.rows(self.MODULE) if str(c.get("来源标识")) == str(source_ref)), None
        )
        if entry is None and position["last_entry"] is None and not position["confirmed_entries"]:
            return {"source": source_ref, "found": False}
        return {
            "source": source_ref,
            "found": True,
            "last_entry": position["last_entry"],
            "offset": entry.get("位点偏移") if entry else (
                position["last_entry"] or "0"
            ),
            "consumed_at": entry.get("消费时刻") if entry else None,
            "confirmed_entries": position["confirmed_entries"],
            "pending_entries": position["pending_entries"],
        }
