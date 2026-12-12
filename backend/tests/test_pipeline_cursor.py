"""连续确认位点、断线续办与幂等签收的领域契约测试。

场景（来源 edge-a，路由目标甲、乙）：
41 全部签收；42 甲签收、乙未确认；43 全部签收。缺口在 42 时位点停在 41，
43 的签收保留；42 的补办只能涉及乙；重启/双节点续办不产生重复投递与重复签收。
"""
from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.services import service_for
from app import store as store_module
from app import services as services_registry
from app.services.claim import ClaimService
from app.services.cursor import CursorService
from app.services.destination import DestinationService
from app.services.entry import EntryService
from app.services.filter import FilterService
from app.services.metrics import MetricsService
from app.services.quarantine import QuarantineService
from app.services.receipt import ReceiptService
from app.services.retry import RetryService
from app.services.route import RouteService
from app.services.source import SourceService


def _rebuild_registry():
    """让共享 store 单例指向隔离库并清空模块表，再重建领域服务注册表。

    各服务模块在导入时已 `from app.store import store`，因此不能替换 store
    对象，只能复用同一对象、切换其底层数据库。
    """
    import sqlite3

    store = store_module.store
    fresh_path = Path(os.environ["WORKBENCH_DB"])
    fresh_path.parent.mkdir(parents=True, exist_ok=True)
    if fresh_path.exists():
        fresh_path.unlink()
    store.path = fresh_path
    with sqlite3.connect(fresh_path) as db:
        db.execute("CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)")
        db.executemany(
            "INSERT OR IGNORE INTO modules VALUES (?,?)",
            [(name, "[]") for name in __import__("app.seed", fromlist=["SEED_ROWS"]).SEED_ROWS],
        )

    # 路由函数通过 service_for 取注册表实例；先把各服务模块在导入时绑定的
    # 模块级 store 全部指向同一共享单例，再实例化服务，确保读写都落在隔离库。
    import importlib

    for module_name in [
        "source", "filter", "entry", "destination", "route", "claim",
        "receipt", "retry", "quarantine", "cursor", "metrics", "base",
    ]:
        module = importlib.import_module(f"app.services.{module_name}")
        if hasattr(module, "store"):
            module.store = store_module.store

    services_registry.SERVICES.clear()
    service_classes = [
        ("source", SourceService),
        ("filter", FilterService),
        ("entry", EntryService),
        ("destination", DestinationService),
        ("route", RouteService),
        ("claim", ClaimService),
        ("receipt", ReceiptService),
        ("retry", RetryService),
        ("quarantine", QuarantineService),
        ("cursor", CursorService),
        ("metrics", MetricsService),
    ]
    for name, cls in service_classes:
        services_registry.SERVICES[name] = cls()


class PipelineCursorTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"WORKBENCH_DB": str(Path(temp) / "workbench.sqlite3")})
        )
        _rebuild_registry()

        self.source = "edge-a"
        self._setup_routes()
        self.entry_ids = {seq: self._create_entry(seq) for seq in (41, 42, 43, 44)}

    def _setup_routes(self):
        svc = service_for
        svc("destination").create_entry({
            "目标名称": "甲", "接收地址": "tcp://a", "传输协议": "tcp",
        })
        svc("destination").create_entry({
            "目标名称": "乙", "接收地址": "tcp://b", "传输协议": "tcp",
        })
        svc("route").create_entry({
            "规则名称": "r-a", "来源标识": self.source, "目标名称": "甲", "优先级": "1",
        })
        svc("route").create_entry({
            "规则名称": "r-b", "来源标识": self.source, "目标名称": "乙", "优先级": "2",
        })
        svc("filter").create_entry({
            "过滤器名称": "edge", "匹配条件": f"source={self.source}",
            "处理动作": "accept", "执行顺序": "1",
        })

    def _create_entry(self, seq: int) -> int:
        entry, missing = service_for("entry").create_entry({
            "时间戳": "2026-12-12",
            "日志级别": "INFO",
            "消息摘要": f"条目{seq}",
            "来源标识": self.source,
        })
        self.assertFalse(missing)
        return entry["id"]

    # ------------------------------------------------------------------
    def test_continuous_cursor_holds_at_gap_and_keeps_later_signoff(self):
        cursor = service_for("cursor")
        e41, e42, e43 = self.entry_ids[41], self.entry_ids[42], self.entry_ids[43]

        # 41 全部签收 → 位点 41
        service_for("receipt").record_receipt(str(e41), "甲", "success", self.source)
        service_for("receipt").record_receipt(str(e41), "乙", "success", self.source)
        pos = cursor.recompute_cursor(self.source)["position"]
        self.assertEqual(pos["last_entry"], str(e41))

        # 42 只有甲签收 → 缺口未补齐，位点仍停在 41
        service_for("receipt").record_receipt(str(e42), "甲", "success", self.source)
        pos = cursor.recompute_cursor(self.source)["position"]
        self.assertEqual(pos["last_entry"], str(e41))

        # 43 全部签收 → 43 的签收保留，但位点仍停在 41
        service_for("receipt").record_receipt(str(e43), "甲", "success", self.source)
        service_for("receipt").record_receipt(str(e43), "乙", "success", self.source)
        pos = cursor.get_cursor(self.source)
        self.assertEqual(pos["last_entry"], str(e41))
        self.assertIn(str(e43), pos["confirmed_entries"])
        pending_refs = [item["entry_ref"] for item in pos["pending_entries"]]
        self.assertIn(str(e42), pending_refs)
        gap42 = next(item for item in pos["pending_entries"] if item["entry_ref"] == str(e42))
        self.assertEqual(gap42["missing"], ["乙"])

        # 42 补齐乙的签收 → 位点直接连续推进到 43
        service_for("receipt").record_receipt(str(e42), "乙", "success", self.source)
        pos = cursor.get_cursor(self.source)
        self.assertEqual(pos["last_entry"], str(e43))

    def test_gap_fill_only_touches_missing_destination_and_is_idempotent(self):
        receipt_svc = service_for("receipt")
        e42 = self.entry_ids[42]
        receipt_svc.record_receipt(str(e42), "甲", "success", self.source)
        first_a = receipt_svc.success_receipt(self.source, str(e42), "甲")

        # 重复确认甲：返回原记录，编号不变，不新增成功回执
        again = receipt_svc.record_receipt(str(e42), "甲", "success", self.source)
        self.assertTrue(again["reused"])
        self.assertEqual(again["receipt"]["id"], first_a["id"])
        self.assertEqual(again["receipt"]["登记编号"], first_a["登记编号"])

        # 乙的成功回执只有一条；失败记录不计签收
        receipt_svc.record_receipt(str(e42), "乙", "failed", self.source)
        self.assertFalse(receipt_svc.is_signed(self.source, str(e42), "乙"))
        ok = receipt_svc.record_receipt(str(e42), "乙", "success", self.source)
        self.assertFalse(ok["reused"])
        receipt_svc.record_receipt(str(e42), "乙", "success", self.source)
        successes = [
            r for r in receipt_svc.find_receipts(self.source, str(e42), "乙")
            if r["发送状态"] == "success"
        ]
        self.assertEqual(len(successes), 1)
        # 甲的签收编号始终未变
        self.assertEqual(
            receipt_svc.success_receipt(self.source, str(e42), "甲")["登记编号"],
            first_a["登记编号"],
        )

    def test_other_source_same_number_cannot_fill_gap(self):
        receipt_svc = service_for("receipt")
        cursor = service_for("cursor")
        e41, e42 = self.entry_ids[41], self.entry_ids[42]
        for dest in ("甲", "乙"):
            receipt_svc.record_receipt(str(e41), dest, "success", self.source)
        receipt_svc.record_receipt(str(e42), "甲", "success", self.source)
        # 另一来源 edge-b 的同号日志（相同条目编号）签收，不能填补 edge-a 的缺口
        receipt_svc.record_receipt(str(e42), "乙", "success", "edge-b")
        pos = cursor.get_cursor(self.source)
        self.assertEqual(pos["last_entry"], str(e41))
        self.assertFalse(receipt_svc.is_signed(self.source, str(e42), "乙"))

    def test_lease_idempotency_and_restart_resume_single_delivery(self):
        claim_svc = service_for("claim")
        receipt_svc = service_for("receipt")
        e42 = self.entry_ids[42]
        # 模拟「乙已收妥、转发服务尚未持久化乙的回执时重启」：
        # 只持久化了对乙的有效租约，没有回执。
        first = claim_svc.acquire_forward_lease(str(e42), "乙", source_ref=self.source)
        self.assertFalse(first["reused"])
        token = first["lease"]["token"]

        # 两台采集节点同时从 41 续办、重新领取 → 都复用同一条租约，不会重复投递
        node1 = claim_svc.acquire_forward_lease(str(e42), "乙", source_ref=self.source, worker="node-1")
        node2 = claim_svc.acquire_forward_lease(str(e42), "乙", source_ref=self.source, worker="node-2")
        self.assertTrue(node1["reused"] and node2["reused"])
        self.assertEqual(node1["lease"]["id"], node2["lease"]["id"])
        leases = claim_svc.find_leases(self.source, str(e42), "乙")
        self.assertEqual(len(leases), 1)

        # 迟到回执经 ack 补办：token 错误被拒
        bad = receipt_svc.acknowledge(self.source, str(e42), "乙", "wrong-token")
        self.assertFalse(bad["ok"])
        ok = receipt_svc.acknowledge(self.source, str(e42), "乙", token)
        self.assertTrue(ok["ok"])

        # 乙的实际接收（成功签收）次数仍为一次
        successes = [
            r for r in receipt_svc.find_receipts(self.source, str(e42), "乙")
            if r["发送状态"] == "success"
        ]
        self.assertEqual(len(successes), 1)

        # 已签收后再次领取：返回 already_signed，不产生新租约
        again = claim_svc.acquire_forward_lease(str(e42), "乙", source_ref=self.source)
        self.assertTrue(again["already_signed"])
        self.assertEqual(len(claim_svc.find_leases(self.source, str(e42), "乙")), 1)

        # 重复 ack：幂等返回原签收
        dup = receipt_svc.acknowledge(self.source, str(e42), "乙", token)
        self.assertTrue(dup["reused"])
        self.assertEqual(dup["receipt"]["id"], ok["receipt"]["id"])

    def test_resume_plan_skips_signed_and_active_lease(self):
        claim_svc = service_for("claim")
        receipt_svc = service_for("receipt")
        cursor = service_for("cursor")
        e41, e42, e43 = self.entry_ids[41], self.entry_ids[42], self.entry_ids[43]

        for dest in ("甲", "乙"):
            receipt_svc.record_receipt(str(e41), dest, "success", self.source)
        cursor.recompute_cursor(self.source)
        # 42：甲已签收；乙持有有效租约（已投递、等回执）
        receipt_svc.record_receipt(str(e42), "甲", "success", self.source)
        lease_b = claim_svc.acquire_forward_lease(str(e42), "乙", source_ref=self.source)
        # 43：全部签收
        for dest in ("甲", "乙"):
            receipt_svc.record_receipt(str(e43), dest, "success", self.source)

        plan = cursor.continuous_position(self.source)
        self.assertEqual(plan["last_entry"], str(e41))

        # 续办决策：直接复用端点内部的位点/租约判定逻辑（端点的 Query 默认值
        # 是 FieldInfo，不能绕过 HTTP 直接以关键字方式调用）。
        claim_svc = service_for("claim")
        pending = {}
        for ref in sorted(
            (str(r["id"]) for r in service_for("entry").list_entries(size=1_000_000)[0]
             if str(r.get("来源标识", "")) == self.source),
            key=int,
        ):
            if int(ref) <= int(plan["last_entry"]):
                continue
            confirmation = cursor.entry_confirmation(self.source, ref)
            targets = []
            for item in confirmation["destinations"]:
                if item["signed"]:
                    state = "signed"
                elif claim_svc.active_lease(self.source, ref, item["destination"]) is not None:
                    state = "lease_active"
                else:
                    state = "needs_dispatch"
                targets.append({"destination": item["destination"], "state": state})
            pending[ref] = {"targets": targets}
        self.assertNotIn(str(e41), pending)
        targets = {t["destination"]: t["state"] for t in pending[str(e42)]["targets"]}
        self.assertEqual(targets["甲"], "signed")
        self.assertEqual(targets["乙"], "lease_active")
        # 43 虽全部签收但因 42 缺口仍在 pending 列表，状态均为 signed
        self.assertTrue(
            all(t["state"] == "signed" for t in pending[str(e43)]["targets"])
        )
        self.assertIsNotNone(lease_b["lease"]["token"])


if __name__ == "__main__":
    unittest.main()
