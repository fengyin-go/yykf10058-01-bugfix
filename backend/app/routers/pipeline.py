"""日志转发管道端点：跨模块调度 entry→filter→claim→receipt，
失败经 retry→quarantine，消费位点按「连续确认位点」跟踪。

关键语义：
- 转发按「来源+条目+目标」幂等：已签收目标不重发，有效租约不重复领取；
- 只有条目全部路由目标都成功签收，该条目才算确认；
- 消费位点只停在连续确认的最后条目，缺口未补齐不会被后续条目顶过去，也不回退；
- 断线续办依据持久化的租约与回执决定还要发给谁，迟到回执走 ack 端点补办。
"""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query

from app.schemas import ActionResult
from app.services import service_for

router = APIRouter(prefix="/api/pipeline", tags=["转发管道"])


def _failure_set(simulate_failure: bool, fail_destinations: list[str] | None) -> set[str]:
    if fail_destinations:
        return {item.strip() for item in fail_destinations if item and item.strip()}
    return {"*"} if simulate_failure else set()


def _is_failed(dest_name: str, failures: set[str]) -> bool:
    return "*" in failures or dest_name in failures


@router.post("/forward-entry")
def forward_entry(
    entry_id: int = Query(..., ge=1, description="日志条目ID"),
    source_ref: str = Query(..., description="来源标识"),
    simulate_failure: bool = Query(default=False, description="模拟全部目标发送失败以测试重试流程"),
    fail_destinations: list[str] | None = Query(
        default=None, description="模拟指定目标发送失败，可重复传入"
    ),
) -> ActionResult:
    """
    执行完整转发管道（按目标幂等）：
    entry(日志条目) → filter(过滤器链匹配) → route(路由目标) →
    claim(转发租约，已签收/有效租约跳过) → receipt(转发回执)
    失败自动进入 retry→quarantine，最后按回执重算连续确认位点。
    """
    entry_svc = service_for("entry")
    filter_svc = service_for("filter")
    route_svc = service_for("route")
    claim_svc = service_for("claim")
    receipt_svc = service_for("receipt")
    retry_svc = service_for("retry")
    cursor_svc = service_for("cursor")

    entry = entry_svc.get_entry(entry_id)
    if entry is None:
        return ActionResult(ok=False, message=f"日志条目 {entry_id} 不存在")

    entry_ref = str(entry_id)
    failures = _failure_set(simulate_failure, fail_destinations)

    match_result = filter_svc.match_entry(entry)
    if not match_result.get("matched"):
        return ActionResult(ok=False, message="日志条目未通过过滤器链匹配")

    destinations = route_svc.resolve_destinations(source_ref)
    if not destinations:
        return ActionResult(ok=False, message=f"来源 {source_ref} 无路由目标")

    results = []
    any_failed = False
    for dest in destinations:
        dest_name = dest.get("destination", {}).get("目标名称", "unknown")

        # 已签收目标：不重发、不新建租约，原始签收编号保持不变。
        existing_receipt = receipt_svc.success_receipt(source_ref, entry_ref, dest_name)
        if existing_receipt is not None:
            results.append({
                "destination": dest_name,
                "status": "success",
                "skipped": True,
                "reason": "目标已签收，跳过重复投递",
                "lease": None,
                "receipt": existing_receipt,
            })
            continue

        # 有效租约（上一轮已领取但未结案，例如重启/断线）：不重复投递。
        active = claim_svc.active_lease(source_ref, entry_ref, dest_name)
        if active is not None:
            results.append({
                "destination": dest_name,
                "status": "pending",
                "skipped": True,
                "reason": "存在未结案有效租约，等待收件方回执",
                "lease": active,
                "receipt": None,
            })
            continue

        lease_result = claim_svc.acquire_forward_lease(
            entry_ref, dest_name, source_ref=source_ref
        )
        lease = lease_result.get("lease")
        send_failed = _is_failed(dest_name, failures)
        send_status = "failed" if send_failed else "success"

        receipt = receipt_svc.record_receipt(
            entry_ref, dest_name, send_status, source_ref=source_ref
        ).get("receipt")

        if send_failed:
            claim_svc.settle_lease(int(lease["id"]), str(receipt["登记编号"]), failed=True)
            retry_result = retry_svc.schedule_retry(entry_ref, f"转发失败:{dest_name}", max_retries=3)
            if retry_result.get("exceeded"):
                quarantine_svc = service_for("quarantine")
                quarantine_svc.isolate_entry(entry_ref, f"重试超限：转发失败:{dest_name}")
            any_failed = True
        else:
            claim_svc.settle_lease(int(lease["id"]), str(receipt["登记编号"]), failed=False)

        results.append({
            "destination": dest_name,
            "lease": lease,
            "receipt": receipt,
            "status": send_status,
            "skipped": False,
        })

    cursor_result = cursor_svc.recompute_cursor(source_ref)
    pipeline_status = "failed" if any_failed else "success"
    return ActionResult(
        ok=True,
        message=(
            f"转发完成: {len(results)} 条目标, 状态 {pipeline_status}, "
            f"连续确认位点 {cursor_result['position']['last_entry']}"
        ),
        entry={
            "entry_id": entry_id,
            "source": source_ref,
            "filter_match": match_result,
            "destinations": results,
            "pipeline_status": pipeline_status,
            "cursor": cursor_result["position"],
        },
    )


@router.get("/resume")
def resume(
    source_ref: str = Query(..., description="来源标识"),
    entry_id: int | None = Query(default=None, ge=1, description="可选，限定单个条目"),
) -> ActionResult:
    """断线续办：依据连续确认位点和每个目标关联的签收，返回还要发给谁。

    位点之前的条目不再处理；位点之后的条目逐目标核对，已签收的跳过、
    有有效租约的等待回执、其余目标列出待补发。
    """
    cursor_svc = service_for("cursor")
    position = cursor_svc.continuous_position(source_ref)
    last = position["last_entry"]
    last_num = int(last) if last is not None else 0

    entry_svc = service_for("entry")
    refs = [
        str(r.get("id"))
        for r in entry_svc.list_entries(size=1_000_000)[0]
        if str(r.get("来源标识", "")) == str(source_ref)
    ]
    refs = sorted(refs, key=lambda value: int(value))
    if entry_id is not None:
        refs = [ref for ref in refs if int(ref) == entry_id]

    plan = []
    for ref in refs:
        if int(ref) <= last_num:
            continue
        confirmation = cursor_svc.entry_confirmation(source_ref, ref)
        claim_svc = service_for("claim")
        targets = []
        for item in confirmation["destinations"]:
            dest_name = item["destination"]
            if item["signed"]:
                state = "signed"
            elif claim_svc.active_lease(source_ref, ref, dest_name) is not None:
                state = "lease_active"
            else:
                state = "needs_dispatch"
            targets.append({
                "destination": dest_name,
                "state": state,
                "receipt_no": item["receipt_no"],
            })
        plan.append({"entry_ref": ref, "confirmed": confirmation["confirmed"], "targets": targets})

    return ActionResult(
        ok=True,
        message=f"来源 {source_ref} 从连续确认位点 {last} 续办",
        entry={
            "source": source_ref,
            "last_continuous_entry": last,
            "confirmed_entries": position["confirmed_entries"],
            "pending": plan,
        },
    )


@router.post("/acknowledge-delivery")
def acknowledge_delivery(
    entry_id: int = Query(..., ge=1, description="日志条目ID"),
    source_ref: str = Query(..., description="来源标识"),
    destination: str = Query(..., description="目标名称"),
    token: str = Query(..., description="领取租约时返回的一次性 token"),
) -> ActionResult:
    """补办收件方签收证明（迟到回执）：校验租约 token 后幂等落成功回执，
    只影响指定来源、指定条目、指定目标，并立即重算连续确认位点。"""
    receipt_svc = service_for("receipt")
    cursor_svc = service_for("cursor")
    entry_ref = str(entry_id)

    result = receipt_svc.acknowledge(source_ref, entry_ref, destination, token)
    if not result.get("ok"):
        status = result.pop("status", 409) if "status" in result else 409
        return ActionResult(ok=False, message=result.get("message", "回执确认失败"), entry=result)

    position = cursor_svc.recompute_cursor(source_ref)["position"]
    return ActionResult(
        ok=True,
        message=f"目标 {destination} 对条目 {entry_id} 的签收已补办，连续确认位点 {position['last_entry']}",
        entry={"receipt": result["receipt"], "reused": result.get("reused"), "cursor": position},
    )


@router.get("/entry-status")
def entry_status(
    entry_id: int = Query(..., ge=1, description="日志条目ID"),
    source_ref: str | None = Query(default=None, description="可选，按来源过滤租约/回执"),
) -> ActionResult:
    """查询日志条目的完整转发管道状态（含逐目标租约与签收核对）。"""
    entry_svc = service_for("entry")
    snapshot = entry_svc.pipeline_snapshot(entry_id, source_ref)
    if not snapshot.get("found"):
        return ActionResult(ok=False, message=f"日志条目 {entry_id} 不存在")
    return ActionResult(ok=True, message="查询成功", entry=snapshot)


@router.post("/retry-entry")
def retry_entry(
    entry_id: int = Query(..., ge=1, description="日志条目ID"),
    max_retries: int = Query(default=3, ge=1, le=10),
) -> ActionResult:
    """对失败的转发条目执行重试；超限则自动隔离。"""
    retry_svc = service_for("retry")
    quarantine_svc = service_for("quarantine")

    entry_ref = str(entry_id)
    result = retry_svc.schedule_retry(entry_ref, "手动重试", max_retries)

    if result.get("exceeded"):
        iso = quarantine_svc.isolate_entry(entry_ref, "手动重试超限")
        return ActionResult(ok=True, message="重试超限，已隔离", entry={"quarantine": iso, "retry_info": result})

    return ActionResult(ok=True, message=f"重试已预定，第 {result.get('retry_count')} 次", entry=result)


@router.get("/pipeline-metrics")
def pipeline_metrics(
    dest_name: str | None = Query(default=None, description="可选，指定目标名称查看单目标统计"),
) -> ActionResult:
    """管道吞吐量统计：入站/出站/成功率/失败率/重试/隔离。"""
    metrics_svc = service_for("metrics")
    if dest_name:
        result = metrics_svc.compute_destination_metrics(dest_name)
        return ActionResult(ok=True, message=f"目标 {dest_name} 统计", entry=result)

    stats = metrics_svc.aggregate_pipeline_metrics()
    return ActionResult(ok=True, message="全局管道统计", entry=stats)


@router.get("/pipeline-overview")
def pipeline_overview() -> ActionResult:
    """管道全貌：所有模块概览汇总。"""
    entries = service_for("entry").list_entries(size=200)[0]
    receipts = service_for("receipt").list_entries(size=200)[0]
    retries = service_for("retry").list_entries(size=200)[0]
    quarantines = service_for("quarantine").list_isolated()
    sources = service_for("source").list_entries(size=200)[0]
    destinations = service_for("destination").list_entries(size=200)[0]
    routes = service_for("route").list_entries(size=200)[0]
    cursors = service_for("cursor").list_entries(size=200)[0]

    overview = {
        "pipeline_stages": [
            {"stage": "entry", "entity": "日志条目", "count": len(entries)},
            {"stage": "filter", "entity": "过滤器链", "count": len(service_for("filter").list_entries(size=200)[0])},
            {"stage": "claim", "entity": "转发租约", "count": len(service_for("claim").list_entries(size=200)[0])},
            {"stage": "receipt", "entity": "转发回执", "count": len(receipts)},
            {"stage": "retry", "entity": "重试计划", "count": len(retries)},
            {"stage": "quarantine", "entity": "异常隔离", "count": len(quarantines)},
            {"stage": "cursor", "entity": "消费进度", "count": len(cursors)},
            {"stage": "metrics", "entity": "管道统计", "count": len(service_for("metrics").list_entries(size=200)[0])},
        ],
        "source_count": len(sources),
        "destination_count": len(destinations),
        "route_count": len(routes),
        "entry_count": len(entries),
        "receipt_count": len(receipts),
        "retry_count": len(retries),
        "quarantine_count": len(quarantines),
    }
    return ActionResult(ok=True, message="管道全貌", entry=overview)


@router.get("/cursor-position")
def cursor_position(source_ref: str = Query(..., description="来源标识")) -> ActionResult:
    """查询指定来源的连续确认位点及逐目标签收核对信息。"""
    cursor_svc = service_for("cursor")
    result = cursor_svc.get_cursor(source_ref)
    if not result.get("found"):
        return ActionResult(ok=False, message=f"来源 {source_ref} 暂无消费进度")
    return ActionResult(ok=True, message=f"来源 {source_ref} 连续确认位点", entry=result)


@router.post("/quarantine-review")
def quarantine_review(
    entry_id: int = Query(..., ge=1, description="隔离条目ID"),
    action: str = Query(..., description="release 或 reject"),
) -> ActionResult:
    """复查隔离条目：释放回管道，或永久拒绝。"""
    quarantine_svc = service_for("quarantine")
    entries = [
        q for q in quarantine_svc.list_isolated()
        if str(q.get("条目编号")) == str(entry_id)
    ]
    if not entries:
        return ActionResult(ok=False, message=f"条目 {entry_id} 不在隔离中")

    entry = entries[0]
    if action == "release":
        quarantine_svc.run_action(entry.get("id"), "撤回记录")
        return ActionResult(ok=True, message=f"条目 {entry_id} 已从隔离释放")
    elif action == "reject":
        quarantine_svc.run_action(entry.get("id"), "确认隔离")
        return ActionResult(ok=True, message=f"条目 {entry_id} 已永久隔离")
    return ActionResult(ok=False, message=f"未知动作: {action}，可选 release/reject")
