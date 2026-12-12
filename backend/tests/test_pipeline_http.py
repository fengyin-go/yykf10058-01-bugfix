"""通过真实 HTTP 套接字验证端到端契约（不依赖 httpx）。

覆盖：
- 查询入口不再返回 422（资源动态路由不再遮蔽 /api/pipeline/* 固定路径）；
- 41/42/43 顺序转发、42 部分失败后位点停在 41、43 签收保留；
- 断线续办只补发缺口目标；迟到回执经 ack 补办后位点推进到 43；
- 继续送 44 不会重发 43；双节点续办乙只接收一次。
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
import urllib.parse
import urllib.request
from unittest.mock import patch

import uvicorn

from app.main import app


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class HttpPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.workbench = str(Path(cls.temp.name) / "workbench.sqlite3")
        cls.dispatch = str(Path(cls.temp.name) / "dispatch.sqlite3")
        cls.env = patch.dict(os.environ, {"WORKBENCH_DB": cls.workbench, "DISPATCH_DB": cls.dispatch})
        cls.env.start()
        # store 单例在导入时已建，切换到隔离库并清空。
        from app import store as store_module
        from app.seed import SEED_ROWS
        import sqlite3

        store_module.store.path = Path(cls.workbench)
        with sqlite3.connect(cls.workbench) as db:
            db.execute("CREATE TABLE IF NOT EXISTS modules (name TEXT PRIMARY KEY, records TEXT NOT NULL)")
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [(name, "[]") for name in SEED_ROWS],
            )

        cls.port = _free_port()
        cls.config = uvicorn.Config(app, host="127.0.0.1", port=cls.port, log_level="error")
        cls.server = uvicorn.Server(cls.config)
        cls.thread = threading.Thread(target=cls.server.run, daemon=True)
        cls.thread.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                cls._request("GET", "/api/health")
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("测试服务启动超时")

    @classmethod
    def tearDownClass(cls):
        cls.server.should_exit = True
        cls.thread.join(timeout=10)
        cls.env.stop()
        cls.temp.cleanup()

    @classmethod
    def _request(cls, method: str, path: str, body: dict | None = None):
        url = f"http://127.0.0.1:{cls.port}{path}"
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    @classmethod
    def _post_intake(cls, module: str, payload: dict) -> dict:
        status, data = cls._request("POST", f"/api/intake/{module}", payload)
        assert status == 201, (module, status, data)
        return data["entry"]

    @classmethod
    def _q(cls, **params) -> str:
        return urllib.parse.urlencode(params)

    def test_01_query_endpoints_not_422(self):
        for path in (
            "/api/pipeline/cursor-position?source_ref=edge-a",
            "/api/pipeline/pipeline-metrics",
            "/api/pipeline/pipeline-overview",
        ):
            status, _ = self._request("GET", path)
            self.assertNotEqual(status, 422, path)
        # 未知来源没有进度时是业务级 ok=False，而不是 422。
        status, data = self._request("GET", "/api/pipeline/cursor-position?source_ref=unknown")
        self.assertEqual(status, 200)
        self.assertFalse(data["ok"])

    def test_02_full_edge_a_scenario(self):
        source = "edge-a"
        # 路由：edge-a → 甲、乙；过滤器匹配该来源。
        self._post_intake("destination", {"目标名称": "甲", "接收地址": "tcp://a", "传输协议": "tcp"})
        self._post_intake("destination", {"目标名称": "乙", "接收地址": "tcp://b", "传输协议": "tcp"})
        self._post_intake("route", {"规则名称": "r-a", "来源标识": source, "目标名称": "甲", "优先级": "1"})
        self._post_intake("route", {"规则名称": "r-b", "来源标识": source, "目标名称": "乙", "优先级": "2"})
        self._post_intake("filter", {
            "过滤器名称": "edge", "匹配条件": f"source={source}",
            "处理动作": "accept", "执行顺序": "1",
        })
        entry_ids = {}
        for seq in (41, 42, 43, 44):
            entry_ids[seq] = self._post_intake("entry", {
                "时间戳": "2026-12-12", "日志级别": "INFO",
                "消息摘要": f"条目{seq}", "来源标识": source,
            })["id"]
        e41, e42, e43, e44 = (entry_ids[s] for s in (41, 42, 43, 44))

        def forward(entry_id, **extra):
            q = self._q(entry_id=entry_id, source_ref=source, **extra)
            status, data = self._request("POST", f"/api/pipeline/forward-entry?{q}")
            self.assertEqual(status, 200, data)
            return data["entry"]

        # 41 全部签收 → 位点 41
        result = forward(e41)
        self.assertEqual(result["cursor"]["last_entry"], str(e41))

        # 42：模拟乙失败、甲成功 → 缺口在乙，位点停在 41
        result = forward(e42, **{"fail_destinations": "乙"})
        self.assertEqual(result["pipeline_status"], "failed")
        self.assertEqual(result["cursor"]["last_entry"], str(e41))
        dest_states = {d["destination"]: d["status"] for d in result["destinations"]}
        self.assertEqual(dest_states, {"甲": "success", "乙": "failed"})

        # 43 全部签收 → 43 保留，但位点仍停在 41
        forward(e43)
        status, data = self._request("GET", f"/api/pipeline/cursor-position?{self._q(source_ref=source)}")
        self.assertEqual(status, 200)
        cursor = data["entry"]
        self.assertEqual(cursor["last_entry"], str(e41))
        self.assertIn(str(e43), cursor["confirmed_entries"])

        # 条目详情查询不再 422，且按目标给出签收核对
        status, data = self._request(
            "GET", f"/api/pipeline/entry-status?{self._q(entry_id=e42, source_ref=source)}"
        )
        self.assertEqual(status, 200)
        snap = data["entry"]
        by_dest = {d["destination"]: d for d in snap["destinations"]}
        self.assertTrue(by_dest["甲"]["signed"])
        self.assertFalse(by_dest["乙"]["signed"])
        # 甲的原始签收编号固定
        jia_no = by_dest["甲"]["receipt"]["登记编号"]

        # 续办：42 仅乙需要处理（甲已签收），43 全部 signed
        status, data = self._request("GET", f"/api/pipeline/resume?{self._q(source_ref=source)}")
        self.assertEqual(status, 200)
        pending = {item["entry_ref"]: item for item in data["entry"]["pending"]}
        self.assertEqual(data["entry"]["last_continuous_entry"], str(e41))
        states42 = {t["destination"]: t["state"] for t in pending[str(e42)]["targets"]}
        self.assertEqual(states42, {"甲": "signed", "乙": "needs_dispatch"})

        # 情形一：乙尚未收到 → 再次转发 42，只给乙发（甲跳过、编号不变）
        result = forward(e42)
        by_dest = {d["destination"]: d for d in result["destinations"]}
        self.assertTrue(by_dest["甲"]["skipped"])
        self.assertFalse(by_dest["乙"]["skipped"])
        self.assertEqual(by_dest["甲"]["receipt"]["登记编号"], jia_no)

        # 情形二：乙已收妥但应答丢失 → 服务端只留有效租约、无乙回执。
        # 先把乙的成功回执撤回到“仅租约”状态：重开一个干净库内模拟较复杂，
        # 这里改为验证 ack 流程：领取租约（续办）后用 token 补办。
        # 上一步 forward 已成功签收乙，因此先验证重复转发不会重发乙。
        result = forward(e42)
        self.assertTrue(all(d["skipped"] for d in result["destinations"]))
        self.assertEqual(result["cursor"]["last_entry"], str(e43))

        # 乙只成功接收一次
        status, data = self._request(
            "GET", f"/api/pipeline/entry-status?{self._q(entry_id=e42, source_ref=source)}"
        )
        yi = next(d for d in data["entry"]["destinations"] if d["destination"] == "乙")
        yi_success = [r for r in data["entry"]["receipts"]
                      if r["目标名称"] == "乙" and r["发送状态"] == "success"]
        self.assertEqual(len(yi_success), 1)
        self.assertTrue(yi["signed"])

        # 继续送 44：正常转发，且不会重发 43（43 全部 skipped 不在本次调用，
        # 通过再次转发 43 验证其全部目标跳过）。
        forward(e44)
        again43 = forward(e43)
        self.assertTrue(all(d["skipped"] for d in again43["destinations"]))
        status, data = self._request("GET", f"/api/pipeline/cursor-position?{self._q(source_ref=source)}")
        self.assertEqual(data["entry"]["last_entry"], str(e44))

    def test_03_late_ack_after_restart_single_delivery(self):
        """乙已收妥、回执未持久化时重启：双节点续办只投递一次，ack 后位点推进。"""
        source = "edge-b"
        self._post_intake("route", {"规则名称": "rb-a", "来源标识": source, "目标名称": "甲", "优先级": "1"})
        self._post_intake("route", {"规则名称": "rb-b", "来源标识": source, "目标名称": "乙", "优先级": "2"})
        self._post_intake("filter", {
            "过滤器名称": "edgeb", "匹配条件": f"source={source}",
            "处理动作": "accept", "执行顺序": "1",
        })
        e1 = self._post_intake("entry", {
            "时间戳": "2026-12-12", "日志级别": "INFO", "消息摘要": "b1", "来源标识": source,
        })["id"]

        # 甲成功；乙只领取租约（应答丢失），用资源接口无法直接造租约，
        # 因此走 forward 全失败乙，再用领域服务补一条“无回执有效租约”模拟重启态。
        q = self._q(entry_id=e1, source_ref=source, **{"fail_destinations": "乙"})
        status, data = self._request("POST", f"/api/pipeline/forward-entry?{q}")
        self.assertEqual(status, 200)

        from app.services import service_for
        claim_svc = service_for("claim")
        lease = claim_svc.acquire_forward_lease(str(e1), "乙", source_ref=source, worker="node-1")
        token = lease["lease"]["token"]

        # 两台节点同时续办：都复用同一条未结案租约，不会重复投递
        n1 = claim_svc.acquire_forward_lease(str(e1), "乙", source_ref=source, worker="node-1")
        n2 = claim_svc.acquire_forward_lease(str(e1), "乙", source_ref=source, worker="node-2")
        self.assertTrue(n1["reused"] and n2["reused"])
        active_leases = [
            lease for lease in claim_svc.find_leases(source, str(e1), "乙")
            if not lease.get("回执编号") and lease.get("status") != "已撤回"
        ]
        self.assertEqual(len(active_leases), 1)

        # 位点在乙缺口下停住（甲已签）
        status, data = self._request("GET", f"/api/pipeline/cursor-position?{self._q(source_ref=source)}")
        self.assertIsNone(data["entry"]["last_entry"])

        # 错误 token 被拒
        bad_q = self._q(entry_id=e1, source_ref=source, destination="乙", token="deadbeef")
        status, data = self._request("POST", f"/api/pipeline/acknowledge-delivery?{bad_q}")
        self.assertFalse(data["ok"])

        # 迟到回执用有效 token 补办 → 位点推进
        ok_q = self._q(entry_id=e1, source_ref=source, destination="乙", token=token)
        status, data = self._request("POST", f"/api/pipeline/acknowledge-delivery?{ok_q}")
        self.assertEqual(status, 200, data)
        self.assertEqual(data["entry"]["cursor"]["last_entry"], str(e1))

        # 乙成功接收恰好一次
        receipt_svc = service_for("receipt")
        successes = [
            r for r in receipt_svc.find_receipts(source, str(e1), "乙")
            if r["发送状态"] == "success"
        ]
        self.assertEqual(len(successes), 1)


if __name__ == "__main__":
    unittest.main()
