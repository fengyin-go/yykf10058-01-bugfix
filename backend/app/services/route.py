"""路由规则领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：source → route(路由规则) → destination(转发目标)。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class RouteService(BaseModuleService):
    MODULE = "route"
    ENTITY = "路由规则"
    OPERATION_TERM = "发布规则"
    ACTION_HOLD = None
    LIST_FIELDS = ["规则名称", "来源标识", "目标名称", "优先级", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["规则名称", "来源标识", "目标名称"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"发布规则": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    @staticmethod
    def _priority_key(value: Any) -> int:
        """优先级可能是非数字的样例数据，无法解析时排到末尾，避免管道 500。"""
        try:
            return int(str(value).strip())
        except (TypeError, ValueError):
            return 999

    def resolve_destinations(self, source_ref: str) -> list[dict[str, Any]]:
        """根据来源标识解析转发目标列表。"""
        routes = [
            r for r in store.rows(self.MODULE)
            if str(r.get("来源标识", "")) == source_ref
        ]
        routes = sorted(routes, key=lambda r: self._priority_key(r.get("优先级")))
        destinations = []
        for route in routes:
            dest_name = route.get("目标名称", "")
            dest = next(
                (d for d in store.rows("destination")
                 if d.get("目标名称") == dest_name), None
            )
            if dest:
                destinations.append({
                    "route_name": route.get("规则名称"),
                    "destination": dest,
                    "priority": route.get("优先级"),
                })
        return destinations
