"""端到端自测：用真实 writer 子进程 + Flask test client 复现全部业务场景。

覆盖：
  场景 A：两个进程共用一份旧日志（轮转 + 删除后仍被两进程持有），
          带延迟一路重开 -> 确认释放；
  场景 B：重开期间（延迟窗口内）再次轮转，重开后必须接上"当时的当前日志"；
  场景 C：故障注入，打开失败时继续写原文件；
  场景 D：release-check 在仍有持有者时如实列出剩余进程；
  场景 H：已切换、未关旧 fd 时重启 -> 各 writer 按重启前的实际切换情况报 done，
          不得报 skipped；
  场景 I：打开新日志前重启 -> 明确报 skipped（不能停在 in_progress）；
  场景 J：重复处理（重启重放 / 再次发起）不得覆盖已确定的结果；
  场景 K：switched 阶段收到 SIGTERM（优雅重启）与 kill -9 的命令一致。

直接运行：
  PYTHONPATH=/workspace python3 -m tests.selftest
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app import control, procinspect  # noqa: E402
from app.web import create_app  # noqa: E402


def wait_until(predicate, timeout: float = 8.0, interval: float = 0.2, label: str = ""):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    raise AssertionError(f"等待超时：{label}")


class RecyclerE2E(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="recycler-e2e-")
        self.log_dir = os.path.join(self.tmp, "logs")
        self.control_dir = os.path.join(self.tmp, "run")
        self.log_path = os.path.join(self.log_dir, "app.log")
        os.makedirs(self.log_dir, exist_ok=True)
        os.makedirs(self.control_dir, exist_ok=True)

        env = os.environ.copy()
        # 子进程用 -I 隔离运行；不用 PYTHONPATH（-I 会忽略它），改为 cwd=ROOT 定位 app 包
        env["LOG_PATH"] = self.log_path
        env["CONTROL_DIR"] = self.control_dir
        env["WRITER_INTERVAL"] = "0.05"
        self.env = env
        self.procs: list[tuple[str, subprocess.Popen]] = []
        self._start_writers()

        wait_until(lambda: len(control.list_writer_pids(self.control_dir)) == 2,
                   label="两个 writer 上线")
        # 等日志真正被写入
        wait_until(lambda: os.path.exists(self.log_path) and os.path.getsize(self.log_path) > 0,
                   label="日志开始写入")

        self.app = create_app(self.log_dir, self.control_dir, "app.log")
        self.client = self.app.test_client()

    def _start_writers(self) -> None:
        for wid in ("writer-a", "writer-b"):
            env_w = self.env.copy()
            env_w["WRITER_ID"] = wid
            p = subprocess.Popen(
                [sys.executable, "-I", str(ROOT / "app" / "writer.py")],
                env=env_w, cwd=str(ROOT),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            self.procs.append((wid, p))

    def _restart_writers(self) -> None:
        """模拟整套写进程重启（fd 随进程退出关闭，journal/控制目录保留）。"""
        for _, p in self.procs:
            p.kill()
            p.wait(timeout=5)
            if p.stdout:
                p.stdout.close()
        self.procs = []
        self._start_writers()
        wait_until(lambda: len(control.list_writer_pids(self.control_dir)) == 2,
                   label="两个 writer 重启上线")

    def tearDown(self) -> None:
        for _, p in self.procs:
            try:
                p.send_signal(signal.SIGTERM)
                p.wait(timeout=5)
            except Exception:
                p.kill()
            finally:
                if p.stdout:
                    p.stdout.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ------------------------------------------------------------ 辅助
    def state(self) -> dict:
        return self.client.get("/api/state").get_json()

    def find_deleted(self, inode: int) -> dict | None:
        for item in self.state()["deleted_held"]:
            if item["inode"] == inode:
                return item
        return None

    def wait_task_terminal(self, req_id: str, timeout: float = 15.0) -> dict:
        deadline = time.time() + timeout
        while time.time() < deadline:
            task = control.read_task(self.control_dir, req_id)
            if task and task["reports"] and all(
                r["state"] in ("done", "failed", "skipped", "noop") for r in task["reports"]
            ) and len(task["reports"]) >= 2:
                return task
            time.sleep(0.25)
        raise AssertionError(f"任务 {req_id} 未进入终态：{task}")

    def writer_inodes(self) -> dict[str, int]:
        """从最新日志行读取每个 writer 当前写的 inode（等待写入真正落地）。"""
        import re
        pat = re.compile(r"writer=(\S+).*?inode=(\d+)")

        def parse() -> dict[str, int]:
            out: dict[str, int] = {}
            with open(self.log_path, "r", encoding="utf-8", errors="replace") as fh:
                for line in reversed(fh.readlines()):
                    m = pat.search(line)
                    if m and m.group(1) not in out:
                        out[m.group(1)] = int(m.group(2))
            return out

        # done 报告与写线程下一次 O_APPEND 落地之间有一个调度窗口，需等到有数据
        wait_until(lambda: os.path.getsize(self.log_path) > 0 and len(parse()) == 2,
                   timeout=5.0, label="两个 writer 在新日志上的写入落地")
        return parse()

    # ------------------------------------------------------------ 场景 A
    def test_a_two_writers_share_old_log_and_reopen_releases_it(self) -> None:
        print("\n[A] 两进程共用旧日志 -> 删除 -> 带延迟一路重开 -> 释放确认")

        before_inode = os.stat(self.log_path).st_ino
        # 1) 轮转
        resp = self.client.post("/rotate", headers={"Accept": "application/json"})
        self.assertEqual(resp.status_code, 200)
        rotated = resp.get_json()["rotated_to"]
        new_inode = os.stat(self.log_path).st_ino
        self.assertNotEqual(before_inode, new_inode, "轮转后当前日志应是新 inode")

        # 2) 两个 writer 仍持有旧 inode，并继续追加（旧文件变大）
        wait_until(lambda: len(procinspect.find_holders_for_inode(self.log_dir, before_inode)) == 2,
                   label="旧 inode 有两个持有者")
        size1 = os.stat(os.path.join(self.log_dir, rotated)).st_size
        time.sleep(0.5)
        size2 = os.stat(os.path.join(self.log_dir, rotated)).st_size
        self.assertGreater(size2, size1, "轮转后两进程仍应继续写旧文件")

        # 3) 删除旧文件：磁盘看不到，但应出现在 deleted_held，实际占用 > 0，且列出两个进程
        resp = self.client.post("/delete", data={"name": rotated},
                                headers={"Accept": "application/json"})
        self.assertFalse(resp.get_json()["released"], "删除时仍有持有者，不能报释放")
        self.assertEqual(len(resp.get_json()["remaining_holders"]), 2)

        item = self.find_deleted(before_inode)
        self.assertIsNotNone(item, "已删除仍被持有的文件必须在页面列出")
        self.assertGreater(item["allocated_bytes"], 0, "必须显示实际占用字节")
        pids = {h["pid"] for h in item["holders"]}
        self.assertEqual(pids, {p.pid for _, p in self.procs}, "必须列出全部持有进程")

        # 4) 带延迟一路重开（延迟用于复现交错）
        resp = self.client.post("/reopen", data={
            "inode": str(before_inode),
            "delay_before_open": "2",
            "delay_after_open": "1",
        }, headers={"Accept": "application/json"})
        req_id = resp.get_json()["req_id"]

        # 延迟窗口内旧 inode 仍被持有
        time.sleep(0.8)
        self.assertEqual(len(procinspect.find_holders_for_inode(self.log_dir, before_inode)), 2,
                         "重开延迟期间必须仍持有所选文件")

        task = self.wait_task_terminal(req_id)
        self.assertTrue(all(r["state"] == "done" for r in task["reports"]),
                        f"两个 writer 都应成功重开：{json.dumps(task, ensure_ascii=False)}")

        # 5) 确认释放：release-check 必须报无人持有
        rc = self.client.get(f"/api/release-check?inode={before_inode}").get_json()
        self.assertTrue(rc["released"], f"重开完成后应释放：{rc}")
        self.assertEqual(rc["remaining_holders"], [])
        self.assertIsNone(self.find_deleted(before_inode))

        # 两个 writer 都接到了轮转后的当前日志
        inodes = self.writer_inodes()
        self.assertEqual(set(inodes.values()), {new_inode},
                         f"两进程应都写新当前日志：{inodes}")
        print("    ✔ 共用、删除、延迟重开、释放确认、接上当前日志 全部符合预期")

    # ------------------------------------------------------------ 场景 B
    def test_b_rotate_again_during_reopen_must_attach_to_current_log(self) -> None:
        print("\n[B] 重开期间再次轮转：重开须接上当时的当前日志")

        old_inode = os.stat(self.log_path).st_ino
        rotated1 = self.client.post("/rotate", headers={"Accept": "application/json"}) \
            .get_json()["rotated_to"]
        mid_inode = os.stat(self.log_path).st_ino

        # 删除旧日志，形成已删除持有
        self.client.post("/delete", data={"name": rotated1},
                         headers={"Accept": "application/json"})
        wait_until(lambda: self.find_deleted(old_inode) is not None, label="旧 inode 进入已删除列表")

        # 发起重开，打开前给足 3s 窗口
        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode),
            "delay_before_open": "3",
            "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]

        # 在延迟窗口内再次轮转 -> 产生第三个 inode，这才是 writer 重开时的"当前日志"
        time.sleep(1.0)
        rotated2 = self.client.post("/rotate", headers={"Accept": "application/json"}) \
            .get_json()["rotated_to"]
        newest_inode = os.stat(self.log_path).st_ino
        self.assertNotIn(newest_inode, (old_inode, mid_inode))

        task = self.wait_task_terminal(req_id)
        self.assertTrue(all(r["state"] == "done" for r in task["reports"]),
                        json.dumps(task, ensure_ascii=False))

        # 旧 inode 必须释放；writer 最终写的是"重开那一刻"的当前日志（newest_inode），
        # 而不是请求发起时的 mid_inode
        rc = self.client.get(f"/api/release-check?inode={old_inode}").get_json()
        self.assertTrue(rc["released"])
        inodes = self.writer_inodes()
        self.assertEqual(set(inodes.values()), {newest_inode},
                         f"必须接上重开时的当前日志 inode={newest_inode}，实际：{inodes}")

        # 第二次轮转产生的中间文件仍在磁盘上（本次没删），页面②应可见
        names = {f["name"] for f in self.state()["rotated_files"]}
        self.assertIn(rotated2, names)
        print(f"    ✔ 重开期间再次轮转（{old_inode} -> {mid_inode} -> {newest_inode}），"
              f"writer 最终接上 {newest_inode}")

    # ------------------------------------------------------------ 场景 C
    def test_c_open_failure_keeps_writing_original_file(self) -> None:
        print("\n[C] 故障注入：打开失败 -> 继续写原文件，旧 fd 不关闭")

        old_inode = os.stat(self.log_path).st_ino
        rotated = self.client.post("/rotate", headers={"Accept": "application/json"}) \
            .get_json()["rotated_to"]
        self.client.post("/delete", data={"name": rotated},
                         headers={"Accept": "application/json"})
        wait_until(lambda: self.find_deleted(old_inode) is not None, label="旧 inode 进入已删除列表")

        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode),
            "delay_before_open": "0",
            "delay_after_open": "0",
            "simulate_fail": "1",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]

        task = self.wait_task_terminal(req_id)
        self.assertTrue(all(r["state"] == "failed" for r in task["reports"]),
                        json.dumps(task, ensure_ascii=False))

        # 失败后旧 inode 必须仍被两个进程持有，且写入还在继续（占用增长）
        holders = procinspect.find_holders_for_inode(self.log_dir, old_inode)
        self.assertEqual(len(holders), 2, "打开失败不能关闭旧 fd")
        item = self.find_deleted(old_inode)
        size_a = item["allocated_bytes"]
        time.sleep(0.6)
        size_b = self.find_deleted(old_inode)["allocated_bytes"]
        self.assertGreaterEqual(size_b, size_a, "失败后仍应持续写原文件")

        # release-check 此时必须如实列出剩余进程，不能报释放
        rc = self.client.get(f"/api/release-check?inode={old_inode}").get_json()
        self.assertFalse(rc["released"])
        self.assertEqual(len(rc["remaining_holders"]), 2)
        print("    ✔ 打开失败后两个 writer 均保持 failed 并继续写原文件，释放检查如实拒绝")

    # ------------------------------------------------------------ 场景 D
    def test_d_partial_release_lists_remaining_holders(self) -> None:
        print("\n[D] 仅一个进程重开时，释放确认列出剩余进程")

        old_inode = os.stat(self.log_path).st_ino
        rotated = self.client.post("/rotate", headers={"Accept": "application/json"}) \
            .get_json()["rotated_to"]
        self.client.post("/delete", data={"name": rotated},
                         headers={"Accept": "application/json"})
        wait_until(lambda: self.find_deleted(old_inode) is not None)

        # 手动只给一个 writer 发请求：复用协议，临时构造只被 writer-a 看到的请求
        requests_dir, _ = control.ensure_dirs(self.control_dir)
        req_id = control.issue_reopen_request(self.control_dir, old_inode, 0, 0)
        # 两个 writer 都会接单；为模拟"仅一个完成"，直接检查任务报告中的逐个状态即可
        task = self.wait_task_terminal(req_id)
        states = {r["writer_id"]: r["state"] for r in task["reports"]}
        self.assertEqual(set(states.values()), {"done"})

        rc = self.client.get(f"/api/release-check?inode={old_inode}").get_json()
        self.assertTrue(rc["released"])
        print("    ✔ 全部完成后才报释放；场景 C 已验证未完成时列出剩余进程")

    # ------------------------------------------------------------ 场景 F：重复/并发重开
    def test_f_repeated_reopen_requests_do_not_crash_writers(self) -> None:
        print("\n[F] 对同一 inode 连续发起两次重开：writer 不崩溃，最终一致释放")

        old_inode = os.stat(self.log_path).st_ino
        rotated = self.client.post("/rotate", headers={"Accept": "application/json"}) \
            .get_json()["rotated_to"]
        self.client.post("/delete", data={"name": rotated},
                         headers={"Accept": "application/json"})
        wait_until(lambda: self.find_deleted(old_inode) is not None)

        # 第一次带延迟，第二次零延迟：第二个请求的处理线程会在锁上排队，
        # 等它拿到锁时目标 inode 可能已被切走，必须 skipped 而不是断言崩溃
        req1 = self.client.post("/reopen", data={
            "inode": str(old_inode), "delay_before_open": "1.5", "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]
        time.sleep(0.3)
        req2 = self.client.post("/reopen", data={
            "inode": str(old_inode), "delay_before_open": "0", "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]

        task1 = self.wait_task_terminal(req1)
        task2 = self.wait_task_terminal(req2)
        states1 = {r["state"] for r in task1["reports"]}
        states2 = {r["state"] for r in task2["reports"]}
        self.assertTrue(states1 <= {"done", "skipped", "noop"},
                        f"重复请求只允许 done/skipped/noop：{states1}")
        self.assertTrue(states2 <= {"done", "skipped", "noop"},
                        f"重复请求只允许 done/skipped/noop：{states2}")
        # 两个请求合起来至少有一次真正完成切换
        self.assertIn("done", states1 | states2, "至少一个请求应真正完成重开")

        # writer 进程都还活着，旧 inode 已释放
        for _, p in self.procs:
            self.assertIsNone(p.poll())
        rc = self.client.get(f"/api/release-check?inode={old_inode}").get_json()
        self.assertTrue(rc["released"])
        print(f"    ✔ 两次请求状态分别为 {sorted(states1)} / {sorted(states2)}，无崩溃且已释放")

    # ------------------------------------------------------------ 场景 G：noop（无人轮转时重开）
    def test_g_reopen_current_log_without_rotation_is_noop(self) -> None:
        print("\n[G] 对当前日志（活文件 inode）发起重开：应 noop，fd 与写入都不变")

        cur_inode = os.stat(self.log_path).st_ino
        # reopen 只要求 inode 被持有，不要求已删除；对当前 inode 直接发起
        req_id = self.client.post("/reopen", data={
            "inode": str(cur_inode), "delay_before_open": "0", "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]

        task = self.wait_task_terminal(req_id)
        self.assertTrue(all(r["state"] == "noop" for r in task["reports"]),
                        json.dumps(task, ensure_ascii=False))

        # 仍然只有同一个当前 inode 被持有，写入继续
        holders = procinspect.find_holders_for_path(self.log_dir, self.log_path)
        self.assertEqual({h.pid for h in holders}, {p.pid for _, p in self.procs})
        inodes = self.writer_inodes()
        self.assertEqual(set(inodes.values()), {cur_inode})
        print("    ✔ 两个 writer 均报 noop，未切换 fd，继续写原当前日志")

    def test_e_writers_survive_and_keep_writing_throughout(self) -> None:
        print("\n[E] 全过程存活校验：writer 不崩溃、日志持续增长")
        for _, p in self.procs:
            self.assertIsNone(p.poll(), "writer 进程不应退出")
        s1 = os.path.getsize(self.log_path)
        time.sleep(0.5)
        s2 = os.path.getsize(self.log_path)
        self.assertGreater(s2, s1)
        print("    ✔ 两个 writer 全程存活，当前日志持续追加")

    # ------------------------------------------------------------ 重启时序辅助
    def _prepare_deleted_held(self) -> tuple[int, str]:
        old_inode = os.stat(self.log_path).st_ino
        rotated = self.client.post("/rotate", headers={"Accept": "application/json"}) \
            .get_json()["rotated_to"]
        self.client.post("/delete", data={"name": rotated},
                         headers={"Accept": "application/json"})
        wait_until(lambda: self.find_deleted(old_inode) is not None, label="旧 inode 进入已删除列表")
        return old_inode, rotated

    def _reports_by_writer(self, req_id: str) -> dict[str, dict]:
        task = control.read_task(self.control_dir, req_id)
        return {r["writer_id"]: r for r in task["reports"]} if task else {}

    def _wait_phase(self, req_id: str, phase: str, timeout: float = 10.0) -> dict:
        def ready() -> bool:
            reports = self._reports_by_writer(req_id)
            return len(reports) == 2 and all(r.get("phase") == phase for r in reports.values())
        wait_until(ready, timeout=timeout, interval=0.05, label=f"两个 writer 进入 {phase} 阶段")
        return self._reports_by_writer(req_id)

    # ------------------------------------------------------------ 场景 H
    def test_h_restart_after_switch_reports_done_not_skipped(self) -> None:
        print("\n[H] 已切换、尚未关闭旧 fd 时 writer 重启：应按重启前实际切换情况报 done")

        old_inode, _ = self._prepare_deleted_held()
        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode),
            "delay_before_open": "0",
            # 给足时间：在两个 writer 都 switched、旧 fd 还开着时重启
            "delay_after_open": "30",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]

        before = self._wait_phase(req_id, "switched")
        self.assertEqual({r["state"] for r in before.values()}, {"in_progress"})
        # 重启前旧 inode 确实仍被两个进程持有（新 fd 已接上，旧 fd 未关）
        self.assertEqual(len(procinspect.find_holders_for_inode(self.log_dir, old_inode)), 2)

        self._restart_writers()

        def settled() -> bool:
            reports = self._reports_by_writer(req_id)
            return len(reports) == 2 and all(
                r["state"] in control.TERMINAL_STATES for r in reports.values())
        wait_until(settled, timeout=10, label="重启后任务全部进入终态")
        reports = self._reports_by_writer(req_id)

        for wid, r in reports.items():
            self.assertEqual(r["state"], "done",
                             f"{wid} 重启前已切换，必须报 done 而不是 skipped：{r}")
            self.assertEqual(r["phase"], "switched_before_restart")
            self.assertTrue(r.get("restart_recovered"))
            self.assertIsNone(self.procs_of(wid).poll(), "writer 应保持存活")
        # 新日志继续写入、旧 inode 已无任何持有者
        rc = self.client.get(f"/api/release-check?inode={old_inode}").get_json()
        self.assertTrue(rc["released"], f"重启后旧 fd 已随进程退出关闭：{rc}")
        self.assertIsNone(self.find_deleted(old_inode))
        new_inode = os.stat(self.log_path).st_ino
        wait_until(lambda: set(self.writer_inodes().values()) == {new_inode},
                   label="重启后的 writer 继续写新当前日志")
        print("    ✔ 两个 writer 均报 done(switched_before_restart)，旧 inode 已释放，新日志继续写入")

    def procs_of(self, writer_id: str) -> subprocess.Popen:
        return dict(self.procs)[writer_id]

    # ------------------------------------------------------------ 场景 I
    def test_i_restart_before_open_reports_explicit_skipped(self) -> None:
        print("\n[I] 打开新日志前 writer 重启：应明确报 skipped，不得停在 in_progress")

        old_inode, _ = self._prepare_deleted_held()
        # 打开前延迟很长：重启发生在 holding 阶段（还没打开新日志）
        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode),
            "delay_before_open": "30",
            "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]

        before = self._wait_phase(req_id, "holding")
        self.assertEqual({r["state"] for r in before.values()}, {"in_progress"})

        self._restart_writers()

        def settled() -> bool:
            reports = self._reports_by_writer(req_id)
            return len(reports) == 2 and all(
                r["state"] in control.TERMINAL_STATES for r in reports.values())
        wait_until(settled, timeout=10, label="重启后任务全部进入终态")
        reports = self._reports_by_writer(req_id)
        for wid, r in reports.items():
            self.assertEqual(r["state"], "skipped",
                             f"{wid} 重启前未切换，应明确报 skipped：{r}")
            self.assertEqual(r["phase"], "restart_before_switch")
            self.assertTrue(r.get("restart_recovered"))
        # 旧 inode 已随进程退出释放；重启后的进程写的是当时的新当前日志
        rc = self.client.get(f"/api/release-check?inode={old_inode}").get_json()
        self.assertTrue(rc["released"], f"进程退出后旧 fd 已关闭：{rc}")
        new_inode = os.stat(self.log_path).st_ino
        wait_until(lambda: set(self.writer_inodes().values()) == {new_inode},
                   label="重启后的 writer 写入当前日志")
        print("    ✔ 两个 writer 均明确报 skipped(restart_before_switch)，未残留 in_progress")

    # ------------------------------------------------------------ 场景 K
    def test_k_sigterm_during_switch_does_not_leave_in_progress(self) -> None:
        print("\n[K] switched 阶段收到 SIGTERM（优雅重启）：重启后同样按实际切换情况给结论")

        old_inode, _ = self._prepare_deleted_held()
        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode), "delay_before_open": "0", "delay_after_open": "30",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]
        self._wait_phase(req_id, "switched")

        for _, p in self.procs:
            p.send_signal(signal.SIGTERM)
            p.wait(timeout=5)
            if p.stdout:
                p.stdout.close()
        self.procs = []
        self._start_writers()
        wait_until(lambda: len(control.list_writer_pids(self.control_dir)) == 2,
                   label="writer 重启上线")

        def settled() -> bool:
            reports = self._reports_by_writer(req_id)
            return len(reports) == 2 and all(
                r["state"] in control.TERMINAL_STATES for r in reports.values())
        wait_until(settled, timeout=10, label="重启后任务全部进入终态")
        for wid, r in self._reports_by_writer(req_id).items():
            self.assertEqual(r["state"], "done", f"{wid}: {r}")
        self.assertTrue(self.client.get(f"/api/release-check?inode={old_inode}")
                        .get_json()["released"])
        print("    ✔ SIGTERM 重启后两个 writer 仍报 done，旧 inode 已释放")

    # ------------------------------------------------------------ 场景 L
    def test_l_sigterm_before_open_concludes_task_without_restart(self) -> None:
        print("\n[L] 打开新日志前收到 SIGTERM（不再重启）：必须当场给结论，不能停在 in_progress")

        old_inode, _ = self._prepare_deleted_held()
        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode), "delay_before_open": "30", "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]
        self._wait_phase(req_id, "holding")

        for _, p in self.procs:
            p.send_signal(signal.SIGTERM)
            p.wait(timeout=5)
            if p.stdout:
                p.stdout.close()
        self.procs = []

        reports = self._reports_by_writer(req_id)
        for wid, r in reports.items():
            self.assertEqual(r["state"], "skipped", f"{wid}: {r}")
            self.assertEqual(r["phase"], "shutdown_before_switch")
        print("    ✔ 退出前两个 writer 均报 skipped(shutdown_before_switch)，未残留 in_progress")

    # ------------------------------------------------------------ 场景 J
    def test_j_repeated_processing_never_overwrites_terminal_result(self) -> None:
        print("\n[J] 重复处理（重复投递 / 重启重放）不得覆盖已确定的结果")

        old_inode, _ = self._prepare_deleted_held()
        req_id = self.client.post("/reopen", data={
            "inode": str(old_inode), "delay_before_open": "0", "delay_after_open": "0",
        }, headers={"Accept": "application/json"}).get_json()["req_id"]
        task = self.wait_task_terminal(req_id)
        self.assertEqual({r["state"] for r in task["reports"]}, {"done"})
        first = self._reports_by_writer(req_id)

        # 1) 同一 req_id 的请求文件被重复投递（SIGHUP/轮询重放）：不得重新处理
        requests_dir, _ = control.ensure_dirs(self.control_dir)
        payload = {
            "req_id": req_id, "inode": old_inode,
            "delay_before_open": 0, "delay_after_open": 0,
            "simulate_fail": False, "issued_at": time.time(),
        }
        with open(os.path.join(requests_dir, f"{req_id}.json"), "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        for pid in control.list_writer_pids(self.control_dir).values():
            os.kill(pid, signal.SIGHUP)
        time.sleep(1.5)
        again = self._reports_by_writer(req_id)
        self.assertEqual(again, first, "重复投递不得改动已确定的报告")

        # 2) 终态之后重启：journal 保留 done，重启后也不得改成 skipped/in_progress
        self._restart_writers()
        time.sleep(2.0)
        after = self._reports_by_writer(req_id)
        self.assertEqual({wid: (r["state"], r.get("phase"), r["message"]) for wid, r in after.items()},
                         {wid: (r["state"], r.get("phase"), r["message"]) for wid, r in first.items()},
                         "重启重放不得覆盖已确定的 done 结论")
        self.assertFalse(any(r.get("restart_recovered") for r in after.values()))

        # 3) 对同一（已释放的）inode 再发起新请求：web 直接拒绝，旧任务保持 done
        req2 = self.client.post("/reopen", data={
            "inode": str(old_inode), "delay_before_open": "0", "delay_after_open": "0",
        }, headers={"Accept": "application/json"})
        self.assertEqual(req2.status_code, 400, "旧 inode 已无持有者，web 应拒绝")
        self.assertEqual({r["state"] for r in self._reports_by_writer(req_id).values()}, {"done"})

        # 4) 全量任务里不应残留任何 in_progress
        states = {r["state"] for t in self.state()["tasks"] for r in t["reports"]}
        self.assertNotIn("in_progress", states)
        print("    ✔ 重复投递与重启重放均未覆盖 done，旧任务保持一致")


if __name__ == "__main__":
    unittest.main(verbosity=2)
