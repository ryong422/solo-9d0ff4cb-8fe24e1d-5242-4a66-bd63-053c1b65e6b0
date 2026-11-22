"""控制目录协议：web 与写进程之间通过 JSON 文件 + SIGHUP 通信。

目录布局（CONTROL_DIR）：
  requests/<req_id>.json              web 下发的重开请求
  status/<req_id>__<writer_id>.json   各写进程回报的状态（原子 rename 写入）
  writer-<writer_id>.pid              写进程 PID
"""
from __future__ import annotations

import glob
import json
import os
import signal
import time
import uuid
from typing import Any

REQUESTS = "requests"
STATUS = "status"

#: 任务已经得出结论、不允许再被后续重复处理覆盖的状态
TERMINAL_STATES = frozenset({"done", "failed", "skipped", "noop"})


def ensure_dirs(control_dir: str) -> tuple[str, str]:
    requests_dir = os.path.join(control_dir, REQUESTS)
    status_dir = os.path.join(control_dir, STATUS)
    os.makedirs(requests_dir, exist_ok=True)
    os.makedirs(status_dir, exist_ok=True)
    return requests_dir, status_dir


def list_writer_pids(control_dir: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for path in sorted(glob.glob(os.path.join(control_dir, "writer-*.pid"))):
        writer_id = os.path.basename(path)[len("writer-") : -len(".pid")]
        try:
            with open(path, "r", encoding="utf-8") as fh:
                pid = int(fh.read().strip())
            os.kill(pid, 0)  # 确认进程还活着
        except (OSError, ValueError):
            continue
        out[writer_id] = pid
    return out


def issue_reopen_request(
    control_dir: str,
    inode: int,
    delay_before_open: float,
    delay_after_open: float,
    simulate_fail: bool = False,
) -> str:
    requests_dir, _ = ensure_dirs(control_dir)
    req_id = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    payload = {
        "req_id": req_id,
        "inode": inode,
        "delay_before_open": delay_before_open,
        "delay_after_open": delay_after_open,
        "simulate_fail": simulate_fail,
        "issued_at": time.time(),
    }
    tmp = os.path.join(requests_dir, f"{req_id}.json.tmp")
    final = os.path.join(requests_dir, f"{req_id}.json")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False)
        fh.flush()
        os.fsync(fh.fileno())
    os.rename(tmp, final)

    # SIGHUP 让写进程立刻看到请求；轮询是兜底
    for pid in list_writer_pids(control_dir).values():
        try:
            os.kill(pid, signal.SIGHUP)
        except OSError:
            pass
    return req_id


def read_task(control_dir: str, req_id: str) -> dict[str, Any] | None:
    requests_dir, status_dir = ensure_dirs(control_dir)
    # requests/ 里可能有 writer 自己写的遗留说明（见 writer.py），只认 README 里的任务格式
    req_path = os.path.join(requests_dir, f"{req_id}.json")
    if not os.path.exists(req_path):
        return None
    with open(req_path, "r", encoding="utf-8") as fh:
        request = _safe_json(fh)
    if not isinstance(request, dict) or not isinstance(request.get("inode"), int):
        return None

    reports: dict[str, dict[str, Any]] = {}
    for path in sorted(glob.glob(os.path.join(status_dir, f"{req_id}__*.json"))):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                report = _safe_json(fh)
        except OSError:
            continue
        if not isinstance(report, dict) or not isinstance(report.get("writer_id"), str):
            continue
        reports[report["writer_id"]] = report
    return {"request": request, "reports": [reports[k] for k in sorted(reports)]}


def _safe_json(fh: Any) -> Any:
    try:
        return json.load(fh)
    except json.JSONDecodeError:
        return None


def read_writer_report(control_dir: str, req_id: str, writer_id: str) -> dict[str, Any] | None:
    """读取某个 writer 对某请求的最新报告；文件读到一半/损坏时返回 None。"""
    status_dir = os.path.join(control_dir, STATUS)
    path = os.path.join(status_dir, f"{req_id}__{writer_id}.json")
    try:
        with open(path, "r", encoding="utf-8") as fh:
            report = _safe_json(fh)
    except OSError:
        return None
    return report if isinstance(report, dict) else None


def is_terminal_report(report: dict[str, Any] | None) -> bool:
    return bool(report) and report.get("state") in TERMINAL_STATES


def list_tasks(control_dir: str) -> list[dict[str, Any]]:
    requests_dir, _ = ensure_dirs(control_dir)
    tasks = []
    for path in sorted(glob.glob(os.path.join(requests_dir, "*.json"))):
        req_id = os.path.basename(path)[: -len(".json")]
        task = read_task(control_dir, req_id)
        if task:
            tasks.append(task)
    return tasks


def dismiss_task(control_dir: str, req_id: str) -> bool:
    requests_dir, status_dir = ensure_dirs(control_dir)
    req_path = os.path.join(requests_dir, f"{req_id}.json")
    if not os.path.exists(req_path):
        return False
    os.remove(req_path)
    for path in glob.glob(os.path.join(status_dir, f"{req_id}__*.json")):
        try:
            os.remove(path)
        except OSError:
            pass
    return True
