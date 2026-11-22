"""样例日志写进程。

行为要点（配合值班员的回收操作）：
- 持续以 O_APPEND 方式写当前日志文件；
- 收到重开请求后，先打开"当时的当前日志"，打开成功才替换 fd，
  打开失败则继续写原文件（旧 fd 不动）；
- 重开的两个延迟阶段内一直持有所选旧文件，期间网页仍可照常轮转；
- 同时支持轮询控制目录和 SIGHUP 两种触发方式；
- 把每个请求的阶段写入 journal（writer-<id>.json）。进程重启后据此恢复：
  重启前已完成切换的任务报 done，未切换就退出的任务报 skipped，
  已确定的结果不会被重复处理覆盖。
"""
from __future__ import annotations

import json
import os
import signal
import sys
import threading
import time
from typing import Any

if __package__ in (None, ""):  # 允许 python -I /path/to/writer.py 直接启动
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from app import control
    from app import procinspect
else:
    from . import control
    from . import procinspect


def _status_fields(report: dict[str, Any]) -> dict[str, Any]:
    """从 journal 条目还原一份写入 status/ 的报告（去掉内部字段）。"""
    return {k: v for k, v in report.items()
            if k not in ("written_at", "writer_id", "pid")}


class LoggerWriter:
    def __init__(
        self,
        writer_id: str,
        log_path: str,
        control_dir: str,
        interval: float = 0.2,
    ) -> None:
        self.writer_id = writer_id
        self.log_path = os.path.abspath(log_path)
        self.log_dir = os.path.dirname(self.log_path)
        self.control_dir = os.path.abspath(control_dir)
        self.requests_dir = os.path.join(self.control_dir, "requests")
        self.status_dir = os.path.join(self.control_dir, "status")
        self.interval = interval

        self._fd: int | None = None
        self._fd_inode: int | None = None
        self._lock = threading.RLock()
        self._journal_lock = threading.Lock()
        self._stop = threading.Event()
        self._seen_requests: set[str] = set()
        self._seen_lock = threading.Lock()
        # 处理中的请求线程：收到 SIGTERM 后要等它们把结论写完再退出
        self._handlers: set[threading.Thread] = set()
        self._handlers_lock = threading.Lock()
        self._counter = 0
        self._started_at = time.time()
        # 本进程（含重启前的上一段生命周期）已经确认切换走的 inode：
        # 对它们的请求只能报告"已切换/已释放"，不能因为当前 fd 不再是它而报 skipped
        self._released_targets: set[int] = set()

        os.makedirs(self.requests_dir, exist_ok=True)
        os.makedirs(self.status_dir, exist_ok=True)
        os.makedirs(self.log_dir, exist_ok=True)

    # ------------------------------------------------------------------ 基本操作
    def _open_current_log(self) -> int:
        # O_APPEND 保证多进程/交错写入时不会互相覆盖
        return os.open(self.log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    def _journal_path(self) -> str:
        return os.path.join(self.control_dir, f"writer-{self.writer_id}.json")

    def _load_journal(self) -> dict[str, Any]:
        try:
            with open(self._journal_path(), "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, json.JSONDecodeError):
            return {}
        return data if isinstance(data, dict) else {}

    def _journal_tasks(self) -> dict[str, dict[str, Any]]:
        tasks = self._load_journal().get("tasks")
        return tasks if isinstance(tasks, dict) else {}

    def _update_journal(self, mutate: Any) -> None:
        """在锁内读-改-写 journal（原子 rename），并限制保留条数。"""
        with self._journal_lock:
            data = self._load_journal()
            tasks = data.get("tasks")
            if not isinstance(tasks, dict):
                tasks = {}
            mutate(tasks)
            if len(tasks) > 500:
                keep = sorted(tasks.items(), key=lambda kv: kv[1].get("written_at", 0))[-500:]
                tasks = dict(keep)
            data.update({
                "writer_id": self.writer_id,
                "pid": os.getpid(),
                "started_at": self._started_at,
                "tasks": tasks,
            })
            path = self._journal_path()
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False)
                fh.flush()
                os.fsync(fh.fileno())
            os.rename(tmp, path)

    def _save_journal(self) -> None:
        self._update_journal(lambda tasks: None)

    def _remember(self, req_id: str, report: dict[str, Any]) -> None:
        """把某请求的最新结论记入 journal；terminal 结论保留首次的值。"""
        def mutate(tasks: dict[str, Any]) -> None:
            if control.is_terminal_report(tasks.get(req_id)):
                return
            entry = {k: v for k, v in report.items()
                     if k not in ("message", "writer_id", "pid", "written_at")}
            entry["message"] = str(report.get("message", ""))[:300]
            entry["written_at"] = time.time()
            tasks[req_id] = entry

        self._update_journal(mutate)

    def _read_request(self, req_id: str) -> dict[str, Any] | None:
        path = os.path.join(self.requests_dir, f"{req_id}.json")
        try:
            with open(path, "r", encoding="utf-8") as fh:
                req = json.load(fh)
        except (OSError, json.JSONDecodeError):
            return None
        return req if isinstance(req, dict) and isinstance(req.get("inode"), int) else None

    def start(self) -> None:
        self._fd = self._open_current_log()
        self._fd_inode = os.fstat(self._fd).st_ino

        # 先按上一段生命周期的 journal 给未完成任务下结论，再开始接新请求
        self._recover_from_journal()

        self._write_pidfile()
        self._save_journal()

        signal.signal(signal.SIGHUP, self._on_sighup)
        signal.signal(signal.SIGTERM, self._on_sigterm)

        watcher = threading.Thread(target=self._watch, name=f"{self.writer_id}-watch", daemon=True)
        writer = threading.Thread(target=self._run, name=f"{self.writer_id}-write", daemon=True)
        watcher.start()
        writer.start()
        self._stop.wait()
        self._drain_handlers()

    def _drain_handlers(self, timeout: float = 2.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._handlers_lock:
                pending = [t for t in self._handlers if t.is_alive()]
            if not pending:
                return
            for t in pending:
                t.join(min(0.1, max(0.0, deadline - time.time())))

    def _recover_from_journal(self) -> None:
        """进程重启后的状态收尾。

        - 重启前已切换（journal phase=switched）：旧 fd 随进程退出关闭，
          本进程已不再持有目标 inode -> 明确报 done，而不是 skipped；
        - 重启前还没打开新日志（holding/restarting/尚未接单）就退出 -> 明确报 skipped，
          绝不留下 in_progress；
        - 已是终态的结论原样保留，重复处理不得覆盖。
        """
        journal = self._load_journal()
        tasks = journal.get("tasks")
        if not isinstance(tasks, dict):
            tasks = {}
        for req_id, entry in tasks.items():
            if not isinstance(entry, dict):
                continue
            report = entry
            target = report.get("target_inode")
            if isinstance(target, int) and (
                report.get("state") == "done"
                or (report.get("state") == "in_progress" and report.get("phase") == "switched")
            ):
                self._released_targets.add(target)
            if control.is_terminal_report(report):
                # journal 已是终态：若 status 丢失或停在 in_progress，按 journal 补写。
                # journal 先于 status 落盘，所以这种情况只会把结论补齐，不会改动结论本身。
                status = control.read_writer_report(self.control_dir, req_id, self.writer_id)
                if not control.is_terminal_report(status) and self._read_request(req_id) is not None:
                    self._write_status_file(req_id, _status_fields(report))
            elif self._read_request(req_id) is not None:
                self._report(req_id, self._restart_conclusion(report), remember_only=False)

        # 重启前已下发、但上一段生命周期还没来得及接单的请求：也要给明确结论
        for name in sorted(os.listdir(self.requests_dir)):
            if not name.endswith(".json"):
                continue
            req_id = name[: -len(".json")]
            if req_id in tasks:
                continue
            req = self._read_request(req_id)
            if req is None:
                continue
            issued_at = float(req.get("issued_at", 0) or 0)
            if not (0 < issued_at < self._started_at):
                # 不是重启前下发的请求（例如刚好在本进程启动后创建）：交给轮询正常处理
                continue
            if control.is_terminal_report(
                control.read_writer_report(self.control_dir, req_id, self.writer_id)
            ):
                continue
            target = req["inode"]
            if target in self._released_targets:
                self._report(req_id, {
                    "state": "done",
                    "phase": "switched_before_restart",
                    "message": "重启前已完成切换，目标 inode 已不再被本进程持有",
                    "target_inode": target,
                    "held_inode": self._fd_inode,
                    "restart_recovered": True,
                })
            else:
                self._report(req_id, {
                    "state": "skipped",
                    "phase": "restart_before_processing",
                    "message": "请求在进程重启前下发且未及处理，重启后不重放；如需重开请重新发起",
                    "target_inode": target,
                    "held_inode": self._fd_inode,
                    "restart_recovered": True,
                })

    def _restart_conclusion(self, entry: dict[str, Any]) -> dict[str, Any]:
        state = entry.get("state")
        phase = entry.get("phase")
        target = entry.get("target_inode")
        held = self._fd_inode
        common = {
            "target_inode": target,
            "held_inode": held,
            "restart_recovered": True,
        }
        if state == "in_progress" and phase == "switched":
            new_inode = entry.get("new_inode")
            return {
                "state": "done",
                "phase": "switched_before_restart",
                "message": (f"重启前已完成切换（新 inode={new_inode}）；旧 fd 随进程退出关闭，"
                            f"本进程不再持有旧 inode={target}，当前写 inode={held}"),
                "new_inode": new_inode,
                **common,
            }
        if state in ("failed", "skipped"):
            return {
                **{k: v for k, v in entry.items() if k != "message"},
                "message": f"重启前已确定结果（{state}），保留原结论：{entry.get('message', '')}",
                **common,
            }
        if state == "done":
            # 已 done 的任务不需要重启推断；只有 status 丢失时才由调用方补齐
            return {**entry, **common}
        if state == "noop":
            return {**entry, **common}
        # in_progress 的 holding / restarting：打开新日志前就退出了
        return {
            "state": "skipped",
            "phase": "restart_before_switch",
            "message": (f"进程在打开新日志前退出（重启前未切换，phase={phase or 'unknown'}）；"
                        f"旧 fd 已随进程退出关闭，本进程当前写 inode={held}"),
            **common,
        }

    def _interrupted(self, req_id: str, target_inode: int, held_inode: int | None,
                     switched_inode: int | None = None) -> None:
        """收到 SIGTERM 时给未完成任务下结论，避免进程退出后一直显示 in_progress。

        切换已完成（switched_inode 非空）-> done：旧 fd 随进程退出关闭；
        还没打开新日志 -> skipped。
        """
        if switched_inode is not None:
            self._report(req_id, {
                "state": "done",
                "phase": "switched_then_shutdown",
                "message": (f"已切换到 inode={switched_inode}；收到退出信号，"
                            f"旧 inode={target_inode} 随进程退出关闭，不再被本进程持有"),
                "target_inode": target_inode,
                "held_inode": switched_inode,
                "new_inode": switched_inode,
            })
        else:
            self._report(req_id, {
                "state": "skipped",
                "phase": "shutdown_before_switch",
                "message": (f"收到退出信号时还没打开新日志（旧 inode={target_inode} 未切换）；"
                            f"旧 fd 随进程退出关闭，如需重开请重新发起"),
                "target_inode": target_inode,
                "held_inode": held_inode,
            })

    def _on_sigterm(self, signum: int, frame: Any) -> None:
        self._stop.set()

    def _on_sighup(self, signum: int, frame: Any) -> None:
        # 轮询线程每秒也会检查，这里立即触发一次
        threading.Thread(target=self._poll_once, name="sighup-poll", daemon=True).start()

    def _pidfile(self) -> str:
        return os.path.join(self.control_dir, f"writer-{self.writer_id}.pid")

    def _write_pidfile(self) -> None:
        with open(self._pidfile(), "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))

    def _write_line(self, note: str = "") -> None:
        line = (
            f"{time.strftime('%Y-%m-%dT%H:%M:%S')} pid={os.getpid()} "
            f"writer={self.writer_id} seq={self._counter} inode={self._fd_inode} {note}\n"
        )
        with self._lock:
            if self._fd is None:
                return
            try:
                os.write(self._fd, line.encode("utf-8"))
            except OSError as exc:
                # 写失败不应让进程崩溃
                print(f"[{self.writer_id}] write failed: {exc}", flush=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            self._counter += 1
            self._write_line()
            self._stop.wait(self.interval)

    # ------------------------------------------------------------------ 重开请求
    def _watch(self) -> None:
        while not self._stop.is_set():
            try:
                self._poll_once()
            except Exception as exc:  # 控制目录异常不应打死进程
                print(f"[{self.writer_id}] poll error: {exc}", flush=True)
            self._stop.wait(1.0)

    def _poll_once(self) -> None:
        try:
            names = sorted(os.listdir(self.requests_dir))
        except FileNotFoundError:
            return
        for name in names:
            if not name.endswith(".json"):
                continue
            req_id = name[: -len(".json")]
            with self._seen_lock:
                if req_id in self._seen_requests:
                    continue
                self._seen_requests.add(req_id)  # 先占位：SIGHUP 与轮询并发时只认领一次
            req = self._read_request(req_id)
            if req is None:
                with self._seen_lock:
                    self._seen_requests.discard(req_id)
                continue
            thread = threading.Thread(
                target=self._handle_request,
                args=(req_id, req),
                name=f"reopen-{req_id}",
                daemon=True,
            )
            with self._handlers_lock:
                self._handlers.add(thread)
            thread.start()

    def _status_path(self, req_id: str) -> str:
        return os.path.join(self.status_dir, f"{req_id}__{self.writer_id}.json")

    def _write_status_file(self, req_id: str, status: dict[str, Any]) -> None:
        path = self._status_path(req_id)
        tmp = path + ".tmp"
        payload = {"writer_id": self.writer_id, "pid": os.getpid(), **status}
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.rename(tmp, path)

    def _report(self, req_id: str, status: dict[str, Any], remember_only: bool = False) -> None:
        """落盘一个报告；磁盘上已有同一任务的终态时不覆盖（重复处理保护）。

        先写 journal 再写 status：若进程恰好在这两步之间退出，重启后以 journal
        为准补写 status，不会把已确定的结论退回 in_progress。
        """
        payload = {"writer_id": self.writer_id, "pid": os.getpid(), **status}
        existing = control.read_writer_report(self.control_dir, req_id, self.writer_id)
        if control.is_terminal_report(existing) and existing.get("target_inode") == payload.get("target_inode"):
            self._remember(req_id, existing)
            return
        self._remember(req_id, payload)
        if not remember_only:
            self._write_status_file(req_id, status)

    def _handle_request(self, req_id: str, req: dict[str, Any]) -> None:
        target_inode = req.get("inode")
        if not isinstance(target_inode, int):
            return

        # 重复请求：已有终态结论时直接保留，不重新处理
        existing = control.read_writer_report(self.control_dir, req_id, self.writer_id)
        if control.is_terminal_report(existing):
            self._remember(req_id, existing)
            return
        journal_entry = self._journal_tasks().get(req_id)
        if control.is_terminal_report(journal_entry):
            self._report(req_id, journal_entry)
            return

        issued_at = float(req.get("issued_at", 0) or 0)
        issued_before_restart = 0 < issued_at < self._started_at

        with self._lock:
            holding = self._fd_inode == target_inode
            current_inode = self._fd_inode
        if not holding:
            if target_inode in self._released_targets and issued_before_restart:
                # 重启前已经切换走并关闭了旧 fd：原任务的结果是"已完成"，不是 skipped
                self._report(req_id, {
                    "state": "done",
                    "phase": "switched_before_restart",
                    "message": (f"重启前已完成切换，旧 inode={target_inode} 随重启关闭；"
                                f"本进程当前写 inode={current_inode}"),
                    "target_inode": target_inode,
                    "held_inode": current_inode,
                    "restart_recovered": True,
                })
            else:
                self._report(req_id, {
                    "state": "skipped",
                    "message": "本进程未持有目标 inode（已切到别的日志）",
                    "target_inode": target_inode,
                    "held_inode": current_inode,
                })
            return

        delay1 = float(req.get("delay_before_open", 0))
        delay2 = float(req.get("delay_after_open", 0))
        simulate_fail = bool(req.get("simulate_fail", False))

        def st(phase: str, message: str, **extra: Any) -> None:
            self._report(req_id, {
                "state": "in_progress",
                "phase": phase,
                "message": message,
                "target_inode": target_inode,
                "held_inode": self._fd_inode,
                **extra,
            })

        # 阶段 1：仍持有旧文件，网页可在此期间再次轮转
        st("holding", f"持有所选旧日志 inode={target_inode}，{delay1:.1f}s 后开始重开")
        if self._stop.wait(delay1):
            self._interrupted(req_id, target_inode, self._fd_inode)
            return

        with self._lock:
            old_fd = self._fd
            old_inode = self._fd_inode
            if old_fd is None or old_inode != target_inode:
                # 进入延迟窗口后 fd 被别的请求切换走了：本次请求放弃，不动当前 fd
                self._report(req_id, {
                    "state": "skipped",
                    "message": f"延迟结束时已不再持有目标 inode={target_inode}"
                               f"（当前 inode={old_inode}），跳过本次重开",
                    "target_inode": target_inode,
                    "held_inode": old_inode,
                })
                return

            # 记录"准备打开新日志"：若进程此刻退出，重启后据此明确报未切换
            st("restarting", f"准备打开当前日志，旧 inode={target_inode} 仍被持有", new_inode=None)

            if simulate_fail:
                # 故障注入：故意打开一个不存在目录里的文件，验证失败分支
                fail_path = os.path.join(self.log_dir, "no_such_dir", "will_fail.log")
                try:
                    new_fd = os.open(fail_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
                except OSError as exc:
                    new_fd = None
                    fail_error = f"{type(exc).__name__}: {exc.strerror or exc}"
            else:
                try:
                    new_fd = self._open_current_log()
                except OSError as exc:
                    new_fd = None
                    fail_error = f"{type(exc).__name__}: {exc.strerror or exc}"

            if new_fd is None:
                # 打开失败：不动旧 fd，继续写原文件
                self._report(req_id, {
                    "state": "failed",
                    "phase": "open_failed",
                    "message": f"打开当前日志失败，继续写原文件 inode={old_inode}：{fail_error}",
                    "target_inode": target_inode,
                    "held_inode": old_inode,
                })
                return

            try:
                new_inode = os.fstat(new_fd).st_ino
            except OSError as exc:
                os.close(new_fd)
                self._report(req_id, {
                    "state": "failed",
                    "phase": "stat_failed",
                    "message": f"stat 新日志失败，继续写原文件：{exc}",
                    "target_inode": target_inode,
                    "held_inode": old_inode,
                })
                return

            if new_inode == old_inode:
                # 当前日志就是自己（无人轮转）：无需切换，关掉新 fd 即可
                os.close(new_fd)
                self._report(req_id, {
                    "state": "noop",
                    "phase": "same_inode",
                    "message": "当前日志与所持文件为同一 inode，无需切换",
                    "target_inode": target_inode,
                    "held_inode": old_inode,
                })
                return

        # 先把新 fd 定下来并记入 journal，再对外报 switched：
        # 之后无论在 delay2 内如何重启，重启后的重放都能据此判定"重启前已切换"。
        with self._lock:
            self._fd = new_fd
            self._fd_inode = new_inode
            self._released_targets.add(target_inode)
            st("switched",
               f"已接上当时的当前日志 inode={new_inode}，仍持有旧 inode={old_inode}，{delay2:.1f}s 后关闭",
               new_inode=new_inode)

        if self._stop.wait(delay2):
            self._interrupted(req_id, target_inode, self._fd_inode, switched_inode=self._fd_inode)
            return

        with self._lock:
            try:
                os.close(old_fd)
            except OSError as exc:
                self._report(req_id, {
                    "state": "failed",
                    "phase": "close_failed",
                    "message": f"关闭旧 fd 失败：{exc}",
                    "target_inode": target_inode,
                    "held_inode": self._fd_inode,
                })
                return
            self._report(req_id, {
                "state": "done",
                "message": f"重开完成：旧 inode={old_inode} 已释放，当前写 inode={self._fd_inode}",
                "target_inode": target_inode,
                "held_inode": self._fd_inode,
                "new_inode": self._fd_inode,
            })


    # ------------------------------------------------------------------ 自检辅助
    def current_inode(self) -> int | None:
        with self._lock:
            return self._fd_inode

    def holders_view(self) -> list[procinspect.Holder]:
        return procinspect.find_holders_for_path(self.log_dir, self.log_path)


def main() -> None:
    writer_id = os.environ.get("WRITER_ID", "w1")
    log_path = os.environ.get("LOG_PATH", "/var/log/recycler/app.log")
    control_dir = os.environ.get("CONTROL_DIR", "/var/run/log-recycler")
    interval = float(os.environ.get("WRITER_INTERVAL", "0.2"))

    writer = LoggerWriter(writer_id, log_path, control_dir, interval)
    writer.start()


if __name__ == "__main__":
    main()
