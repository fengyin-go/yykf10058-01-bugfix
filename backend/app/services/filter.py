"""过滤器链领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：filter(过滤器链匹配) → 决定日志条目是否进入转发管道。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class FilterService(BaseModuleService):
    MODULE = "filter"
    ENTITY = "过滤器链"
    OPERATION_TERM = "发布过滤"
    ACTION_HOLD = None
    LIST_FIELDS = ["过滤器名称", "匹配条件", "处理动作", "执行顺序", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["过滤器名称", "匹配条件", "处理动作"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"发布过滤": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def match_entry(self, entry: dict[str, Any]) -> dict[str, Any]:
        """对日志条目执行过滤器链匹配。"""
        filters = store.rows(self.MODULE)
        filters = sorted(filters, key=lambda f: self._order_key(f.get("执行顺序")))
        matched = []
        for flt in filters:
            condition = str(flt.get("匹配条件", ""))
            action = str(flt.get("处理动作", "accept"))
            if self._eval_condition(entry, condition):
                matched.append({"filter": flt, "action": action})
        return {"matched": len(matched) > 0, "applied": matched, "count": len(matched)}

    @staticmethod
    def _order_key(value: Any) -> int:
        """执行顺序可能是非数字的样例数据，无法解析时排到末尾，避免管道 500。"""
        try:
            return int(str(value).strip())
        except (TypeError, ValueError):
            return 999

    @staticmethod
    def _eval_condition(entry: dict, condition: str) -> bool:
        """简单的条件评估：level=ERROR, source=app1, contains=error 等。"""
        if not condition:
            return True
        parts = condition.split("=", 1)
        if len(parts) != 2:
            return condition.casefold() in str(entry.values()).casefold()
        key, val = parts[0].strip(), parts[1].strip()
        if key == "level" or key == "日志级别":
            return str(entry.get("日志级别", "")).upper() == val.upper()
        if key == "source" or key == "来源标识":
            return str(entry.get("来源标识", "")) == val
        if key == "contains":
            return val.casefold() in str(entry).casefold()
        return True
