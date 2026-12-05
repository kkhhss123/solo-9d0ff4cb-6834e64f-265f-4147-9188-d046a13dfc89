#!/usr/bin/env python3
"""CI 分片退役演练台 —— 端到端自测脚本（仅用 Python 标准库）。

默认模式：为每个场景在临时数据目录中启动一个真实的
``python -m drill.server`` 子进程，跑完交错上报 / 切换 / 失败回滚 /
移库 / 真实进程重启等全部断言，最后汇总。

对已用 Docker Compose 启动的服务，可运行轻量在线冒烟：
    python scripts/self_test.py --base-url http://localhost:8000

退出码 0 表示全部断言通过。
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PY = sys.executable

# ------------------------------------------------------------------ helpers


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def http(method: str, base: str, path: str, body=None, timeout: float = 30.0):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"raw": raw}
        return exc.code, payload


def get_text(base: str, path: str, timeout: float = 10.0) -> str:
    with urllib.request.urlopen(base + path, timeout=timeout) as resp:
        return resp.read().decode("utf-8")


class Checker:
    def __init__(self, name: str):
        self.name = name
        self.failures: list[str] = []
        self.passes = 0

    def check(self, cond: bool, msg: str) -> bool:
        if cond:
            self.passes += 1
            print(f"  \033[32mPASS\033[0m  {msg}")
        else:
            self.failures.append(msg)
            print(f"  \033[31mFAIL\033[0m  {msg}")
        return bool(cond)

    def require(self, cond: bool, msg: str):
        if not self.check(cond, msg):
            raise AssertionError(msg)


class Server:
    """管理一个真实的 Flask 子进程及其临时数据目录。"""

    def __init__(
        self,
        scenario: str,
        keep_data: bool = False,
        env_extra: dict | None = None,
        legacy_volumes: bool = False,
    ):
        self.scenario = scenario
        self.data_dir = Path(tempfile.mkdtemp(prefix=f"drill-selftest-{scenario}-", dir="/tmp"))
        self.keep_data = keep_data
        self.env_extra = env_extra or {}
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.log_path = self.data_dir / "server.log"
        self.proc: subprocess.Popen | None = None
        self._log_fh = None
        if legacy_volumes:
            seed_legacy_volumes(self.data_dir)
        self._start()

    def _start(self):
        env = os.environ.copy()
        env["DRILL_DATA_DIR"] = str(self.data_dir)
        env["DRILL_PORT"] = str(self.port)
        env["DRILL_HOST"] = "127.0.0.1"
        env["PYTHONUNBUFFERED"] = "1"
        env.update(self.env_extra)
        self._log_fh = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            [PY, "-m", "drill.server"],
            cwd=str(REPO),
            env=env,
            stdout=self._log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self._wait_health()

    def _wait_health(self, timeout: float = 45.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                log = self.log_path.read_text(errors="replace")[-5000:] if self.log_path.exists() else ""
                raise RuntimeError(f"服务器进程提前退出 rc={self.proc.returncode}\n--- server log ---\n{log}")
            try:
                status, data = http("GET", self.base, "/api/health", timeout=3)
                if status == 200 and data.get("ok"):
                    return
            except Exception as exc:  # noqa: BLE001
                last = exc
            time.sleep(0.25)
        log = self.log_path.read_text(errors="replace")[-5000:] if self.log_path.exists() else ""
        raise RuntimeError(f"健康检查超时 last={last}\n--- server log ---\n{log}")

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            try:
                os.killpg(os.getpgid(self.proc.pid), 15)
            except (ProcessLookupError, PermissionError):
                self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(self.proc.pid), 9)
                except (ProcessLookupError, PermissionError):
                    self.proc.kill()
                self.proc.wait(timeout=5)
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def restart(self):
        """真实重启：杀进程 -> 同数据目录 -> 新端口拉起。"""
        self.stop()
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self._start()

    def cleanup(self):
        self.stop()
        if not self.keep_data:
            shutil.rmtree(self.data_dir, ignore_errors=True)

    def req(self, method: str, path: str, body=None, expect=(200, 201)):
        status, data = http(method, self.base, path, body)
        if status not in expect:
            raise AssertionError(
                f"{method} {path} 期望 {expect}，实际 {status}: {json.dumps(data, ensure_ascii=False)[:1000]}"
            )
        return data

    def get_op(self, op_id: str):
        _, data = http("GET", self.base, "/api/ops")
        for op in data.get("ops", []):
            if op["id"] == op_id:
                return op
        return None

    def wait_phase(self, op_id: str, terminal=("completed", "failed"), timeout: float = 25.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            op = self.get_op(op_id)
            if op is not None:
                last = op
                if op["phase"] in terminal:
                    return op
            time.sleep(0.15)
        raise AssertionError(f"操作 {op_id} 未到达终态，最后状态：{last}")


def parallel(calls):
    """并发执行无参 callable 列表，返回 (结果列表, 异常列表)。"""
    results: list = [None] * len(calls)
    errors: list = [None] * len(calls)

    def work(i, fn):
        try:
            results[i] = fn()
        except Exception as exc:  # noqa: BLE001
            errors[i] = exc

    threads = [threading.Thread(target=work, args=(i, fn), daemon=True) for i, fn in enumerate(calls)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=40)
    return results, errors


def db_rows(data_dir: Path, shard: str):
    path = data_dir / f"shard_{shard}.db"
    if not path.exists():
        return None
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
    try:
        rows = con.execute(
            "SELECT event_id, artifact, bytes, entry FROM increments ORDER BY rowid"
        ).fetchall()
        return [{"event_id": r[0], "artifact": r[1], "bytes": int(r[2]), "entry": r[3]} for r in rows]
    finally:
        con.close()


# 旧版本（引入 shard_stats 持久计数之前）的分片台账结构。
_LEGACY_SCHEMA = """
CREATE TABLE increments (
    event_id   TEXT NOT NULL PRIMARY KEY,
    artifact   TEXT NOT NULL,
    bytes      INTEGER NOT NULL CHECK (bytes >= 0),
    note       TEXT NOT NULL DEFAULT '',
    client_ts  TEXT NOT NULL DEFAULT '',
    entry      TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE INDEX idx_increments_artifact ON increments(artifact);
CREATE INDEX idx_increments_created ON increments(created_at);
"""

LEGACY_ROWS = {
    "a": [
        ("legacy-a1", "legacy-art", 1000, "旧卷历史", "", "a", "2026-11-01T00:00:00Z"),
        ("legacy-a2", "legacy-art", 2500, "旧卷历史", "", "a", "2026-11-02T00:00:00Z"),
        ("legacy-a3", "other-art", 700, "", "", "a", "2026-11-03T00:00:00Z"),
    ],  # 3 条 / 4200 B
    "b": [
        ("legacy-b1", "legacy-art", 4000, "", "", "b", "2026-11-01T01:00:00Z"),
        ("legacy-b2", "legacy-art", 800, "", "", "b", "2026-11-02T01:00:00Z"),
    ],  # 2 条 / 4800 B
}


def seed_legacy_volumes(data_dir: Path) -> None:
    """在服务启动前写入两份“旧数据卷”：只有 increments，没有 shard_stats。"""
    for shard, rows in LEGACY_ROWS.items():
        path = data_dir / f"shard_{shard}.db"
        con = sqlite3.connect(str(path), timeout=10)
        try:
            con.executescript(_LEGACY_SCHEMA)
            con.executemany(
                "INSERT INTO increments "
                "(event_id, artifact, bytes, note, client_ts, entry, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            con.commit()
        finally:
            con.close()


def card_of(snap: dict, name: str) -> dict:
    return next(x for x in snap["shards"] if x["name"] == name)


def poll_card_during_phase(s: Server, op_id: str, watch_phase: str, card_name: str,
                           deadline_s: float = 12.0, interval: float = 0.08):
    """轮询 /api/state，收集指定阶段内某张卡片的 (events, bytes) 样本。

    返回 ``(samples, phase_samples, statuses)``：samples 为全部采样
    ``(phase, events, bytes)``，phase_samples 仅含 watch_phase 阶段的卡片
    计数，statuses 为 /api/state 的 HTTP 状态。

    注意：状态机的 phase 在合并提交后、op 行更新为 completed 前仍可能短暂
    显示 merging（数毫秒尾窗），此时卡片已可见提交后的新值；因此调用方应
    对“保持窗口前段”的连续样本做断言（保持钩子在提交前阻塞足够久），
    而不是要求所有 phase=merging 标签的样本都是旧值。
    """
    samples: list[tuple] = []
    phase_samples: list[tuple[int, int]] = []
    statuses: list[int] = []
    deadline = time.time() + deadline_s
    while time.time() < deadline:
        status, snap = http("GET", s.base, "/api/state", timeout=5)
        statuses.append(status)
        card = card_of(snap, card_name)
        active = snap.get("active_op")
        phase = active["phase"] if active else (snap.get("latest_op") or {}).get("phase")
        point = (phase, int(card["events"]), int(card["total_bytes"]))
        samples.append(point)
        if phase == watch_phase:
            phase_samples.append((int(card["events"]), int(card["total_bytes"])))
        op_now = s.get_op(op_id)
        if op_now is not None and op_now["phase"] in ("completed", "failed"):
            break
        time.sleep(interval)
    return samples, phase_samples, statuses


def alpha_total_api(s: Server, artifact: str = "alpha"):
    _, q = http("GET", s.base, f"/api/totals?artifact={artifact}")
    return q


# ---------------------------------------------------------------- scenarios


def scenario_basic(s: Server, c: Checker):
    print("\n=== 场景 1：双入口上报 / 查询 / 幂等重放 / 参数校验 ===")
    r = s.req("POST", "/api/report", {"entry": "a", "artifact": "alpha", "bytes": 1000, "event_id": "t1-a1"})
    c.require(r["routed_to"] == "a" and r["duplicate"] is False and r["accounted"] is True,
              "入口 A 增量 t1-a1 提交后入账 shard_a.db")

    r = s.req("POST", "/api/report", {"entry": "b", "artifact": "alpha", "bytes": 2500, "event_id": "t1-b1"})
    c.require(r["routed_to"] == "b", "入口 B 增量 t1-b1 入账 shard_b.db")

    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 3500 and q["unique_events"] == 2, f"alpha 总量=3500、事件=2（实际 {q['total_bytes']}/{q['unique_events']}）")

    status, data = http("POST", s.base, "/api/report",
                        {"entry": "a", "artifact": "alpha", "bytes": 1000, "event_id": "t1-a1"})
    c.check(status == 200 and data.get("duplicate") is True, "同一 event_id 重放返回 200 duplicate，不新增")
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 3500 and q["unique_events"] == 2, "重放后总量仍为 3500（只计一次）")

    status, data = http("POST", s.base, "/api/report",
                        {"entry": "a", "artifact": "alpha", "bytes": 999, "event_id": "t1-a1"})
    c.check(status == 409 and data.get("code") == "CONFLICT", "同 event_id 不同载荷返回 409 冲突")

    for bad_body, label in [
        ({"entry": "c", "artifact": "x", "bytes": 1}, "未知入口"),
        ({"entry": "a", "artifact": "", "bytes": 1}, "空制品名"),
        ({"entry": "a", "artifact": "x", "bytes": -5}, "负字节"),
        ({"entry": "a", "artifact": "x", "bytes": "abc"}, "非整数字节"),
    ]:
        status, _ = http("POST", s.base, "/api/report", bad_body)
        c.check(status == 400, f"校验拒绝：{label} -> HTTP {status}")

    status, _ = http("POST", s.base, "/api/retire/start", {"target": "c"})
    c.check(status == 400, "退役未知分片返回 400")

    s.req("POST", "/api/report", {"entry": "a", "artifact": "beta", "bytes": 4096, "event_id": "t1-a2"})
    _, qall = http("GET", s.base, "/api/totals")
    arts = {a["artifact"]: a for a in qall["artifacts"]}
    c.check(arts["alpha"]["total_bytes"] == 3500 and arts["beta"]["total_bytes"] == 4096,
            "全部制品汇总 alpha=3500 / beta=4096")

    for name in ("shard_a.db", "shard_b.db", "coordinator.db"):
        c.check((s.data_dir / name).exists(), f"数据文件 {name} 已创建")

    html = get_text(s.base, "/")
    c.check("分片退役演练台" in html and "/static/app.js" in html, "演练页 HTML 可访问且引用前端资源")
    js = get_text(s.base, "/static/app.js")
    c.check("/api/report" in js and "/retire/start" in js and "SWITCH_IN_PROGRESS" in js,
            "静态 JS 包含上报、退役与 503 处理逻辑")


def scenario_switch_success(s: Server, c: Checker):
    print("\n=== 场景 2：成功切换 × 上报交错（wait/redirect/超时重试）× 移库 × 真实重启 ===")
    # 基线
    s.req("POST", "/api/report", {"entry": "a", "artifact": "alpha", "bytes": 100, "event_id": "s2-a0"})
    s.req("POST", "/api/report", {"entry": "b", "artifact": "alpha", "bytes": 200, "event_id": "s2-b0"})
    s.req("POST", "/api/report", {"entry": "b", "artifact": "gamma", "bytes": 500, "event_id": "s2-b1"})

    op = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    op_id = op["id"]
    c.require(op["phase"] == "paused" and op["target"] == "a" and op["retained"] == "b",
              "退役 A 启动后停在 paused 生效前检查点，保留 B")

    # 暂停期间仍可上报（双分片各自入账）
    s.req("POST", "/api/report", {"entry": "a", "artifact": "alpha", "bytes": 50, "event_id": "s2-pause-a"})
    s.req("POST", "/api/report", {"entry": "b", "artifact": "alpha", "bytes": 70, "event_id": "s2-pause-b"})
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 420, f"暂停检查点期间上报后 alpha=420（实际 {q['total_bytes']}）")

    # 继续切换，窗口 1500ms
    res = s.req("POST", f"/api/retire/{op_id}/resume", {"switch_delay_ms": 1500})
    c.check(res["op"]["phase"] == "draining", "resume 后进入 draining 切换窗口")

    # 交错上报：短等成功 / 立即转保留库 / 保留入口正常 / 短等超时未入账 / 并发查询
    jobs = [
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "a", "artifact": "alpha", "bytes": 11, "event_id": "s2-wait",
                      "switch_policy": "wait", "wait_timeout_ms": 8000}),
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "a", "artifact": "alpha", "bytes": 22, "event_id": "s2-redir",
                      "switch_policy": "redirect"}),
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "b", "artifact": "alpha", "bytes": 33, "event_id": "s2-b"}),
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "a", "artifact": "alpha", "bytes": 44, "event_id": "s2-timeout",
                      "switch_policy": "wait", "wait_timeout_ms": 150}),
        lambda: [alpha_total_api(s)["total_bytes"] for _ in range(8)
                 if (time.sleep(0.1) is None)],
    ]
    results, errors = parallel(jobs)
    c.check(all(e is None for e in errors), f"并发任务无异常（errors={errors}）")

    st_wait, d_wait = results[0]
    c.check(st_wait == 201 and d_wait.get("routed_to") == "b" and "waited" in d_wait.get("route", ""),
            f"短等上报在切换完成后写入保留库 B（status={st_wait}, route={d_wait.get('route')}）")

    st_redir, d_redir = results[1]
    c.check(st_redir == 201 and d_redir.get("routed_to") == "b"
            and d_redir.get("route") == "redirect_to_retained",
            f"redirect 上报在窗口内立即转到保留库 B（route={d_redir.get('route')}）")

    st_b, d_b = results[2]
    c.check(st_b == 201 and d_b.get("routed_to") == "b", "保留入口 B 的上报照常写入 B")

    st_to, d_to = results[3]
    c.check(st_to == 503 and d_to.get("code") == "SWITCH_IN_PROGRESS",
            f"短等超时的上报返回 503 SWITCH_IN_PROGRESS 且未入账（status={st_to}）")

    observed = results[4]
    c.check(all(v in (420, 442, 475) for v in observed),
            f"切换窗口内并发查询的总量只随已提交增量单调变化（观测到 {sorted(set(observed))}）")

    op_done = s.wait_phase(op_id)
    c.require(op_done["phase"] == "completed", f"退役操作完成（phase={op_done['phase']}, error={op_done.get('error')}）")
    merge = (op_done.get("detail") or {}).get("merge") or {}
    c.check(merge.get("source_events") == 2 and merge.get("inserted") == 2,
            f"合并 A→B 幂等复制 2 条历史（merge={merge}）")

    # 超时事件用同一 event_id 在切换后重试 -> 入账
    st, d = http("POST", s.base, "/api/report",
                 {"entry": "a", "artifact": "alpha", "bytes": 44, "event_id": "s2-timeout"})
    c.check(st == 201 and d.get("routed_to") == "b" and d.get("duplicate") is False,
            "超时未入账的事件在切换完成后同 ID 重试成功，写入保留库")

    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 530 and q["unique_events"] == 8,
            f"交错结束后 alpha 权威总量=530、唯一事件=8（实际 {q['total_bytes']}/{q['unique_events']}）")

    # 重放切换期 redirect 的事件 -> 去重
    st, d = http("POST", s.base, "/api/report",
                 {"entry": "a", "artifact": "alpha", "bytes": 22, "event_id": "s2-redir"})
    c.check(st == 200 and d.get("duplicate") is True, "跨切换重放 s2-redir 被幂等识别")
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 530, "重放后总量仍为 530")

    # 分片卡片计数取自持久计数表：移库前 A=自身 2 行/150B；
    # B=自有 7 行 + 合并副本 2 行 = 9 行/1030B（含 gamma 500）。
    snap_cards = s.req("GET", "/api/state")
    ca0 = card_of(snap_cards, "a")
    cb0 = card_of(snap_cards, "b")
    c.check((ca0["events"], ca0["total_bytes"]) == (2, 150),
            f"移库前 A 卡片按本库实存=2/150（实际 {ca0['events']}/{ca0['total_bytes']}）")
    c.check((cb0["events"], cb0["total_bytes"]) == (9, 1030),
            f"移库前 B 卡片含合并副本=9/1030（实际 {cb0['events']}/{cb0['total_bytes']}）")

    # 存储层对照：朴素 UNION ALL 会把合并副本算两遍；按 event_id 去重才是 530
    rows_a = db_rows(s.data_dir, "a")
    rows_b = db_rows(s.data_dir, "b")
    naive = sum(r["bytes"] for r in rows_a if r["artifact"] == "alpha") + \
            sum(r["bytes"] for r in rows_b if r["artifact"] == "alpha")
    dedup: dict[str, int] = {}
    for r in rows_a + rows_b:
        if r["artifact"] == "alpha":
            dedup.setdefault(r["event_id"], r["bytes"])
    c.check(naive == 680 and sum(dedup.values()) == 530,
            f"存储层对照：朴素并集={naive}（含合并副本），event_id 去重后={sum(dedup.values())}（应 530）")

    # 移走退役库
    detach = s.req("POST", f"/api/retire/{op_id}/detach", {})
    moved = detach.get("moved_files", [])
    c.check(any(p.endswith("shard_a.retired") or "shard_a.retired-" in p for p in moved),
            f"detach 把 shard_a.db 移到归档目录（{[Path(p).name for p in moved]}）")
    c.check(not (s.data_dir / "shard_a.db").exists(), "原位置 shard_a.db 已不存在")
    archives = list((s.data_dir / "retired").glob("shard_a.retired-*.db"))
    c.check(len(archives) == 1, f"retired/ 下存在 1 个归档库（实际 {len(archives)}）")

    # ---- 真实重启进程（同数据目录、新端口）----
    print("  … 重启 Flask 子进程以验证移库后持久化")
    s.restart()
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "retired" and snap["retained_shard"] == "b" and snap["retired_shard"] == "a",
            f"重启后控制面恢复 retired：retired=A retained=B（mode={snap['mode']}）")
    sa = next(x for x in snap["shards"] if x["name"] == "a")
    sb = next(x for x in snap["shards"] if x["name"] == "b")
    c.check(sa["exists"] is False and sa["status"] == "retired_detached", "重启后 A 分片显示已移走/DETACHED，服务不报错")
    c.check(sb["exists"] is True and (sb["events"], sb["total_bytes"]) == (9, 1030),
            f"重启后保留库 B 的持久计数仍为 9/1030（含合并历史，实际 {sb['events']}/{sb['total_bytes']} src={sb.get('stats_source')}）")

    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 530 and q["unique_events"] == 8,
            f"移库+重启后 alpha 全量仍为 530/8（实际 {q['total_bytes']}/{q['unique_events']}）")

    r1 = s.req("POST", "/api/report", {"entry": "a", "artifact": "alpha", "bytes": 9, "event_id": "s2-post-a"})
    r2 = s.req("POST", "/api/report", {"entry": "b", "artifact": "alpha", "bytes": 1, "event_id": "s2-post-b"})
    c.check(r1["routed_to"] == "b" and r2["routed_to"] == "b", "重启后两个入口的新上报都继续写入保留库 B")
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 540 and q["unique_events"] == 10,
            f"重启后继续上报，alpha=540、事件=10（实际 {q['total_bytes']}/{q['unique_events']}）")
    snap_post = s.req("GET", "/api/state")
    sb_post = card_of(snap_post, "b")
    c.check((sb_post["events"], sb_post["total_bytes"]) == (11, 1040),
            f"重启后新入账随事务递增，B 卡片=11/1040（实际 {sb_post['events']}/{sb_post['total_bytes']}）")

    # 被移走的退役库文件本身完好，仍可独立打开核对历史
    archive_rows = _open_archive_alpha(archives[0])
    c.check(archive_rows == 150, f"归档的退役库仍可打开，A 历史 alpha 合计=150（实际 {archive_rows}）")


def _open_archive_alpha(archive_path: Path) -> int:
    con = sqlite3.connect(f"file:{archive_path}?mode=ro", uri=True, timeout=5)
    try:
        row = con.execute("SELECT COALESCE(SUM(bytes),0) FROM increments WHERE artifact='alpha'").fetchone()
        return int(row[0])
    finally:
        con.close()


def scenario_failure(s: Server, c: Checker):
    print("\n=== 场景 3：生效前模拟失败 + 合并故障回滚 + 已确认上报保留 + 再退役成功 ===")
    s.req("POST", "/api/report", {"entry": "a", "artifact": "alpha", "bytes": 1000, "event_id": "s3-a1"})
    s.req("POST", "/api/report", {"entry": "b", "artifact": "alpha", "bytes": 2000, "event_id": "s3-b1"})

    # 3.1 paused 检查点期间仍可上报，然后直接模拟失败
    op1 = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    s.req("POST", "/api/report",
          {"entry": "a", "artifact": "alpha", "bytes": 500, "event_id": "s3-pause", "note": "暂停检查点期间上报"})
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 3500, f"生效前暂停期间上报后 alpha=3500（实际 {q['total_bytes']}）")
    f1 = s.req("POST", f"/api/retire/{op1['id']}/fail", {"reason": "演练：生效前失败"})["op"]
    c.check(f1["phase"] == "failed", "paused 状态模拟失败 -> 操作 failed")
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "dual" and snap["active_op"] is None, "失败后路由模式恢复 dual、无活动操作")

    r = s.req("POST", "/api/report", {"entry": "a", "artifact": "alpha", "bytes": 100, "event_id": "s3-after-paused-fail"})
    c.check(r["routed_to"] == "a", "回滚后入口 A 上报重新写回 shard_a（双分片恢复）")

    # 对已终态操作再 fail -> 409
    status, _ = http("POST", s.base, f"/api/retire/{op1['id']}/fail", {})
    c.check(status == 409, "对已失败操作再次模拟失败返回 409")

    # 3.2 第二次退役：resume 注入 merge 故障，同时交错上报
    op2 = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    s.req("POST", f"/api/retire/{op2['id']}/resume",
          {"switch_delay_ms": 800, "inject_failure": True, "fail_stage": "merge"})

    jobs = [
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "a", "artifact": "alpha", "bytes": 77, "event_id": "s3-redir",
                      "switch_policy": "redirect"}),
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "a", "artifact": "alpha", "bytes": 88, "event_id": "s3-wait",
                      "switch_policy": "wait", "wait_timeout_ms": 8000}),
        lambda: http("POST", s.base, "/api/report",
                     {"entry": "a", "artifact": "alpha", "bytes": 5, "event_id": "s3-normal"}),
    ]
    results, errors = parallel(jobs)
    c.check(all(e is None for e in errors), f"故障交错并发任务无异常（{errors}）")

    st_r, d_r = results[0]
    c.check(st_r == 201 and d_r.get("routed_to") == "b",
            f"故障窗口的 redirect 上报已确认写入 B（status={st_r}）")
    st_w, d_w = results[1]
    c.check(st_w == 201 and d_w.get("routed_to") == "a"
            and d_w.get("route") == "waited_then_restored_home",
            f"短等上报在回滚后改投恢复的 A 库（route={d_w.get('route')}, to={d_w.get('routed_to')}）")
    st_n, d_n = results[2]
    c.check(st_n == 201 and d_n.get("routed_to") == "a",
            f"默认短等上报在回滚后写回 A（route={d_n.get('route')}）")

    op2_done = s.wait_phase(op2["id"])
    c.require(op2_done["phase"] == "failed" and "合并" in (op2_done.get("error") or ""),
              f"合并故障使操作失败并记录原因（{op2_done.get('error')}）")
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "dual", "合并故障回滚后模式恢复 dual")

    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 3770 and q["unique_events"] == 7,
            f"故障后全部已确认上报继续计入总量 alpha=3770/7（实际 {q['total_bytes']}/{q['unique_events']}）")

    rows_a = db_rows(s.data_dir, "a") or []
    rows_b = db_rows(s.data_dir, "b") or []
    ids_a = {r["event_id"] for r in rows_a}
    ids_b = {r["event_id"] for r in rows_b}
    c.check(ids_a == {"s3-a1", "s3-pause", "s3-after-paused-fail", "s3-wait", "s3-normal"},
            f"回滚后 A 库物理包含全部 5 条应在 A 的事件（实际 {sorted(ids_a)}）")
    c.check(ids_b == {"s3-b1", "s3-redir"},
            f"redirect 已确认的 s3-redir 与原 B 事件物理留在 B 库（实际 {sorted(ids_b)}）")
    c.check(not ({"s3-a1", "s3-pause", "s3-after-paused-fail"} & ids_b),
            "失败的合并事务已回滚：A 历史副本未进入 B")

    # 卡片计数同样事务化：合并回滚后 B 卡片只能有自身 2 条/2077B，
    # A 卡片为自身 5 条/1693B——回滚的合并记录不得计入任何计数。
    snap_rb = s.req("GET", "/api/state")
    ca_rb = card_of(snap_rb, "a")
    cb_rb = card_of(snap_rb, "b")
    c.check((ca_rb["events"], ca_rb["total_bytes"]) == (5, 1693),
            f"合并回滚后 A 卡片=自身 5/1693（实际 {ca_rb['events']}/{ca_rb['total_bytes']}）")
    c.check((cb_rb["events"], cb_rb["total_bytes"]) == (2, 2077),
            f"合并回滚后 B 卡片不含回滚副本=2/2077（实际 {cb_rb['events']}/{cb_rb['total_bytes']}）")

    # 重放 redirect 事件仍去重
    st, d = http("POST", s.base, "/api/report",
                 {"entry": "a", "artifact": "alpha", "bytes": 77, "event_id": "s3-redir"})
    c.check(st == 200 and d.get("duplicate") is True, "故障后重放已确认上报仍幂等")
    c.check(alpha_total_api(s)["total_bytes"] == 3770, "重放不改变故障恢复后的总量")

    # 3.3 故障恢复后再次退役 A -> 成功
    op3 = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    s.req("POST", f"/api/retire/{op3['id']}/resume", {"switch_delay_ms": 500})
    jobs2 = [lambda: http("POST", s.base, "/api/report",
                          {"entry": "a", "artifact": "alpha", "bytes": 13, "event_id": "s3-final-redir",
                           "switch_policy": "redirect"})]
    res2, err2 = parallel(jobs2)
    c.check(err2[0] is None and res2[0][0] == 201 and res2[0][1].get("routed_to") == "b",
            "重新退役切换期间 redirect 上报成功")
    op3_done = s.wait_phase(op3["id"])
    c.require(op3_done["phase"] == "completed", f"故障恢复后再次退役成功（{op3_done.get('error')}）")
    merge3 = (op3_done.get("detail") or {}).get("merge") or {}
    c.check(merge3.get("source_events") == 5 and merge3.get("inserted") == 5,
            f"第二次成功合并 A 的 5 条历史（merge={merge3}）")
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 3783 and q["unique_events"] == 8,
            f"再退役成功后 alpha=3783/8（实际 {q['total_bytes']}/{q['unique_events']}）")
    snap_ok = s.req("GET", "/api/state")
    ca_ok = card_of(snap_ok, "a")
    cb_ok = card_of(snap_ok, "b")
    c.check((ca_ok["events"], ca_ok["total_bytes"]) == (5, 1693),
            f"再退役成功后 A 卡片仍为自身实存 5/1693（实际 {ca_ok['events']}/{ca_ok['total_bytes']}）")
    c.check((cb_ok["events"], cb_ok["total_bytes"]) == (8, 3783),
            f"再退役成功后 B 卡片=自有 3 条 + 合并 5 条=8/3783，计数与台账同源（实际 {cb_ok['events']}/{cb_ok['total_bytes']}）")
    s.req("POST", f"/api/retire/{op3['id']}/detach", {})
    c.check(not (s.data_dir / "shard_a.db").exists(), "第二次退役成功后 A 库可移走")
    q = alpha_total_api(s)
    c.check(q["total_bytes"] == 3783, "移库后查询总量保持 3783")


def scenario_abort_window(s: Server, c: Checker):
    print("\n=== 场景 4：切换窗口中手动中止 + 活动操作互斥 ===")
    s.req("POST", "/api/report", {"entry": "a", "artifact": "delta", "bytes": 100, "event_id": "s4-a0"})
    op = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    op_id = op["id"]
    s.req("POST", f"/api/retire/{op_id}/resume", {"switch_delay_ms": 2500})

    wait_job = lambda: http("POST", s.base, "/api/report",
                             {"entry": "a", "artifact": "delta", "bytes": 9, "event_id": "s4-wait",
                              "switch_policy": "wait", "wait_timeout_ms": 8000})
    box: dict = {}

    def waiter():
        box["wait"] = wait_job()

    t = threading.Thread(target=waiter, daemon=True)
    t.start()
    time.sleep(0.6)  # 让等待上报进入 cond 等待
    fail_resp = s.req("POST", f"/api/retire/{op_id}/fail", {"reason": "演练：窗口中手动中止"})
    c.check(fail_resp["op"].get("abort_requested") is True, "fail 接口在 draining 阶段置中止标志")
    t.join(timeout=15)
    st_w, d_w = box.get("wait", (None, {}))
    c.check(st_w == 201 and d_w.get("routed_to") == "a"
            and d_w.get("route") == "waited_then_restored_home",
            f"中止回滚后等待中的上报改投 A（status={st_w}, route={d_w.get('route')}）")

    op_done = s.wait_phase(op_id)
    c.check(op_done["phase"] == "failed" and "中止" in (op_done.get("error") or ""),
            f"窗口中止后操作 failed（{op_done.get('error')}）")
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "dual", "中止后模式恢复 dual")
    q = alpha_total_api(s, "delta")
    c.check(q["total_bytes"] == 109 and q["unique_events"] == 2,
            f"中止场景总量 delta=109/2（实际 {q['total_bytes']}/{q['unique_events']}）")
    rows_a = db_rows(s.data_dir, "a") or []
    c.check("s4-wait" in {r["event_id"] for r in rows_a}, "等待上报在回滚后物理写入 A 库")
    snap_ab = s.req("GET", "/api/state")
    ca_ab = card_of(snap_ab, "a")
    cb_ab = card_of(snap_ab, "b")
    c.check((ca_ab["events"], ca_ab["total_bytes"]) == (2, 109),
            f"中止场景 A 卡片=2/109（实际 {ca_ab['events']}/{ca_ab['total_bytes']}）")
    c.check((cb_ab["events"], cb_ab["total_bytes"]) == (0, 0),
            f"从未使用的 B 卡片保持空账 0/0（实际 {cb_ab['events']}/{cb_ab['total_bytes']}）")

    # 活动操作互斥：paused 未结束时不能再开一个退役
    op2 = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    status, data = http("POST", s.base, "/api/retire/start", {"target": "b"})
    c.check(status == 409 and data.get("code") == "RETIREMENT_STATE", "存在活动退役时再次 start 返回 409")
    s.req("POST", f"/api/retire/{op2['id']}/fail", {})


def scenario_cutover_retry(s: Server, c: Checker):
    """场景 5：合并已提交、切流提交注入失败 -> 两库按实存显示；重试跳过同号不加数。

    该 Server 通过 DRILL_MERGE_HOLD_MS=2000 让合并事务在提交前持有写事务
    2s，从而可以在真实 HTTP 栈上轮询卡片，验证“合并未提交时卡片仍刷新、
    且保持窗口前段只显示已提交数值”。
    """
    print("\n=== 场景 5：合并提交后切流失败 × 卡片实存口径 × 故障重试跳过同号 ===")
    for eid, entry, n in [
        ("s5-a1", "a", 100), ("s5-a2", "a", 200), ("s5-a3", "a", 300),
        ("s5-b1", "b", 50),
    ]:
        s.req("POST", "/api/report",
              {"entry": entry, "artifact": "cut", "bytes": n, "event_id": eid})

    snap = s.req("GET", "/api/state")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check((ca["events"], ca["total_bytes"]) == (3, 600),
            f"基线卡片 A=3/600（实际 {ca['events']}/{ca['total_bytes']}）")
    c.check((cb["events"], cb["total_bytes"]) == (1, 50),
            f"基线卡片 B=1/50（实际 {cb['events']}/{cb['total_bytes']}）")

    # 第一次退役：合并正常提交，随后在“切流状态提交”点注入故障 -> 回滚 dual。
    op = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    op_id = op["id"]
    s.req("POST", f"/api/retire/{op_id}/resume",
          {"switch_delay_ms": 300, "inject_failure": True, "fail_stage": "cutover"})

    _samples, merging, state_statuses = poll_card_during_phase(s, op_id, "merging", "b")
    c.check(all(st == 200 for st in state_statuses),
            f"合并窗口内 /api/state 每次刷新都返回 200（状态码集合 {sorted(set(state_statuses))}）")
    c.check(len(merging) >= 5, f"合并未提交保持窗口采集到 {len(merging)} 个 merging 卡片样本（应 ≥5）")
    c.check(len(merging) >= 5 and all(v == (1, 50) for v in merging[:5]),
            f"合并事务未提交的保持窗口前段，B 卡片连续 5 次显示已提交值 1/50（merging 样本 {sorted(set(merging))}）")
    c.check(merging.count((1, 50)) >= 5,
            f"整个 merging 标签窗口内至少 5 次读到合并前已提交值 1/50（实际 {merging.count((1, 50))} 次）")

    op_done = s.wait_phase(op_id)
    c.require(op_done["phase"] == "failed" and "切流" in (op_done.get("error") or ""),
              f"合并提交后切流故障使操作 failed（{op_done.get('error')}）")
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "dual", "切流失败回滚后模式恢复 dual")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check((ca["events"], ca["total_bytes"]) == (3, 600),
            f"切流失败后 A 按本库实存显示 3/600（实际 {ca['events']}/{ca['total_bytes']}）")
    c.check((cb["events"], cb["total_bytes"]) == (4, 650),
            f"合并已提交：B 按本库实存显示 4/650（自有 50 + 合并 600；实际 {cb['events']}/{cb['total_bytes']}）")
    rows_a = db_rows(s.data_dir, "a") or []
    rows_b = db_rows(s.data_dir, "b") or []
    c.check(len(rows_a) == 3 and len(rows_b) == 4,
            f"物理台账对照 A=3 行、B=4 行（实际 A={len(rows_a)} B={len(rows_b)}）")

    # 回滚为双分片后，A 入口新增一条；重试退役时只有这个新号需要合并。
    r = s.req("POST", "/api/report",
              {"entry": "a", "artifact": "cut", "bytes": 70, "event_id": "s5-a4"})
    c.check(r["routed_to"] == "a", "切流失败回滚后新上报写回 A 本库")
    snap = s.req("GET", "/api/state")
    ca = card_of(snap, "a")
    c.check((ca["events"], ca["total_bytes"]) == (4, 670),
            f"新增后 A 卡片=4/670（实际 {ca['events']}/{ca['total_bytes']}）")

    # 故障重试：第二次退役（无注入），合并同样有提交前保持窗口。
    op2 = s.req("POST", "/api/retire/start", {"target": "a"})["op"]
    op2_id = op2["id"]
    s.req("POST", f"/api/retire/{op2_id}/resume", {"switch_delay_ms": 100})
    _samples2, merging2, statuses2 = poll_card_during_phase(s, op2_id, "merging", "b")
    c.check(all(st == 200 for st in statuses2),
            f"重试合并窗口内 /api/state 每次刷新都返回 200（状态码集合 {sorted(set(statuses2))}）")
    c.check(len(merging2) >= 5, f"重试合并窗口采集到 {len(merging2)} 个 merging 样本（应 ≥5）")
    c.check(all(v == (4, 650) for v in merging2[:5]),
            f"重试合并未提交的保持窗口前段，B 卡片连续 5 次显示已提交值 4/650（merging 样本 {sorted(set(merging2))}）")
    c.check(merging2.count((4, 650)) >= 5,
            f"重试 merging 窗口内至少 5 次读到合并前已提交值 4/650（实际 {merging2.count((4, 650))} 次）")

    op2_done = s.wait_phase(op2_id)
    c.require(op2_done["phase"] == "completed",
              f"故障重试后退役成功（{op2_done.get('error')}）")
    m2 = (op2_done.get("detail") or {}).get("merge") or {}
    c.check(m2.get("source_events") == 4 and m2.get("inserted") == 1
            and m2.get("inserted_bytes") == 70,
            f"重试合并源 4 条、仅新号 s5-a4 实际插入 1 条/70B，3 个同号跳过（merge={m2}）")

    snap = s.req("GET", "/api/state")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check((ca["events"], ca["total_bytes"]) == (4, 670),
            f"重试后 A 卡片仍是自身实存 4/670（实际 {ca['events']}/{ca['total_bytes']}）")
    c.check((cb["events"], cb["total_bytes"]) == (5, 720),
            f"重试跳过的同号记录不加数：B 卡片=5/720（实际 {cb['events']}/{cb['total_bytes']}）")
    rows_b = db_rows(s.data_dir, "b") or []
    c.check(len(rows_b) == 5 and sum(int(r["bytes"]) for r in rows_b) == 720,
            f"B 物理台账 5 行/720B 与卡片计数一致（实际 {len(rows_b)} 行）")
    _, q = http("GET", s.base, "/api/totals?artifact=cut")
    c.check(q["total_bytes"] == 720 and q["unique_events"] == 5,
            f"dual 跨片去重权威总量 cut=720/5（实际 {q['total_bytes']}/{q['unique_events']}）")

    # 移库 + 真实重启：持久计数随卷恢复，A 卡片撤下旧数。
    s.req("POST", f"/api/retire/{op2_id}/detach", {})
    c.check(not (s.data_dir / "shard_a.db").exists(), "重试成功后 A 库移走归档")
    s.restart()
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "retired" and snap["retained_shard"] == "b",
            f"重试流程移库+重启后恢复 retired、保留 B（mode={snap['mode']}）")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check(ca["exists"] is False, "重启后 A 卡片标记库文件已移走")
    c.check((cb["events"], cb["total_bytes"]) == (5, 720),
            f"重启后 B 持久计数仍为 5/720（实际 {cb['events']}/{cb['total_bytes']} src={cb.get('stats_source')}）")
    r = s.req("POST", "/api/report",
              {"entry": "a", "artifact": "cut", "bytes": 10, "event_id": "s5-post"})
    c.check(r["routed_to"] == "b", "重启后两入口新上报继续写入保留 B")
    snap = s.req("GET", "/api/state")
    cb = card_of(snap, "b")
    c.check((cb["events"], cb["total_bytes"]) == (6, 730),
            f"重启后新入账使 B 卡片递增到 6/730（实际 {cb['events']}/{cb['total_bytes']}）")

    # 页面“生成示例流量”在退役移库+重启后也必须路由到保留库，
    # 不得把已移走的 shard_a.db 重建为空库。
    st_seed, d_seed = http("POST", s.base, "/api/seed", {})
    c.check(st_seed == 201 and all(x.get("physical_shard") == "b" for x in d_seed.get("created", [])),
            f"retired+detach 后 /api/seed 201 且 6 条全部物理落 B（status={st_seed}）")
    c.check(not (s.data_dir / "shard_a.db").exists(),
            "seed 没有重建已移走的 shard_a.db")
    snap = s.req("GET", "/api/state")
    cb = card_of(snap, "b")
    c.check(cb["events"] == 12,
            f"6 条示例全部计入保留 B 卡片=12（实际 {cb['events']}）")


def scenario_legacy_stats(s: Server, c: Checker):
    """场景 6：旧数据卷（无 shard_stats）首次接入补齐 → 重启不重扫 → 重置空账。"""
    print("\n=== 场景 6：旧卷首次接入补齐统计 × 重启持久 × 重置从空账起 ===")
    snap = s.req("GET", "/api/state")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check(ca["exists"] and (ca["events"], ca["total_bytes"]) == (3, 4200)
            and ca.get("stats_source") == "backfill",
            f"旧卷 A 首次接入卡片按台账一次性补齐=3/4200、source=backfill（实际 {ca['events']}/{ca['total_bytes']}/{ca.get('stats_source')}）")
    c.check(cb["exists"] and (cb["events"], cb["total_bytes"]) == (2, 4800)
            and cb.get("stats_source") == "backfill",
            f"旧卷 B 首次接入卡片补齐=2/4800、source=backfill（实际 {cb['events']}/{cb['total_bytes']}/{cb.get('stats_source')}）")

    for name, exp_events, exp_bytes in (("a", 3, 4200), ("b", 2, 4800)):
        con = sqlite3.connect(f"file:{s.data_dir}/shard_{name}.db?mode=ro", uri=True, timeout=5)
        try:
            stat_row = con.execute(
                "SELECT events, total_bytes, source FROM shard_stats WHERE id = 1"
            ).fetchone()
            ledger = con.execute(
                "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM increments"
            ).fetchone()
        finally:
            con.close()
        c.check(tuple(stat_row[:2]) == (exp_events, exp_bytes) and stat_row[2] == "backfill"
                and tuple(int(x) for x in ledger) == (exp_events, exp_bytes),
                f"shard_{name}.db 内 shard_stats={tuple(stat_row[:2])} 与台账聚合 {tuple(ledger)} 一致且已落盘")

    for _ in range(8):
        snap = s.req("GET", "/api/state")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check((ca["events"], ca["total_bytes"]) == (3, 4200)
            and (cb["events"], cb["total_bytes"]) == (2, 4800),
            "连续 8 次刷新后旧卷卡片数值稳定（只读计数行）")

    print("  … 重启服务进程，验证旧卷计数持久、无需再次补齐")
    s.restart()
    snap = s.req("GET", "/api/state")
    c.check(snap["mode"] == "dual", "旧卷重启后控制面为 dual，服务正常")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check((ca["events"], ca["total_bytes"]) == (3, 4200)
            and ca.get("stats_source") == "backfill",
            f"重启后 A 计数仍为 3/4200、基线来源保留 backfill（实际 {ca['events']}/{ca['total_bytes']}/{ca.get('stats_source')}）")
    c.check((cb["events"], cb["total_bytes"]) == (2, 4800)
            and cb.get("stats_source") == "backfill",
            f"重启后 B 计数仍为 2/4800（实际 {cb['events']}/{cb['total_bytes']}/{cb.get('stats_source')}）")

    r = s.req("POST", "/api/report",
              {"entry": "a", "artifact": "legacy-art", "bytes": 100, "event_id": "legacy-new"})
    c.check(r["routed_to"] == "a" and r.get("duplicate") is False,
            "旧卷重启后 A 入口新上报正常入账")
    snap = s.req("GET", "/api/state")
    ca = card_of(snap, "a")
    c.check((ca["events"], ca["total_bytes"]) == (4, 4300),
            f"重启后新入账随事务递增，A 卡片=4/4300（实际 {ca['events']}/{ca['total_bytes']}）")

    s.req("POST", "/api/admin/reset", {})
    snap = s.req("GET", "/api/state")
    ca, cb = card_of(snap, "a"), card_of(snap, "b")
    c.check(ca["exists"] and (ca["events"], ca["total_bytes"]) == (0, 0)
            and cb["exists"] and (cb["events"], cb["total_bytes"]) == (0, 0),
            f"重置后两库卡片从空账 0/0 起算（A {ca['events']}/{ca['total_bytes']}，B {cb['events']}/{cb['total_bytes']}）")
    r = s.req("POST", "/api/report",
              {"entry": "b", "artifact": "fresh-art", "bytes": 9, "event_id": "after-reset"})
    c.check(r["routed_to"] == "b", "重置后上报正常写入 B")
    snap = s.req("GET", "/api/state")
    cb = card_of(snap, "b")
    c.check((cb["events"], cb["total_bytes"]) == (1, 9),
            f"重置后 B 卡片=1/9（实际 {cb['events']}/{cb['total_bytes']}）")


# ------------------------------------------------------- external base smoke


def smoke_against(base: str, c: Checker):
    """对已运行（例如 docker compose 启动）的服务做唯一制品交错冒烟。"""
    print(f"\n=== 在线冒烟（--base-url {base}）：交错上报 + 失败回滚 ===")
    tag = f"smoke-{int(time.time())}"
    art = f"smoke-artifact-{tag}"

    def report(entry, bytes_, eid, **extra):
        body = {"entry": entry, "artifact": art, "bytes": bytes_, "event_id": eid, **extra}
        return http("POST", base, "/api/report", body)

    st, d = report("a", 100, f"{tag}-a0")
    c.check(st == 201 and d.get("routed_to") == "a", "冒烟：A 入口上报")
    st, d = report("b", 200, f"{tag}-b0")
    c.check(st == 201 and d.get("routed_to") == "b", "冒烟：B 入口上报")
    _, q = http("GET", base, f"/api/totals?artifact={art}")
    c.check(q["total_bytes"] == 300, f"冒烟：初始总量 300（{q['total_bytes']}）")

    st, d = http("POST", base, "/api/retire/start", {"target": "a"})
    op_id = d["op"]["id"]
    c.check(d["op"]["phase"] == "paused", "冒烟：退役进入暂停点")
    http("POST", base, f"/api/retire/{op_id}/resume",
         {"switch_delay_ms": 1200, "inject_failure": True, "fail_stage": "merge"})
    jobs = [
        lambda: report("a", 77, f"{tag}-redir", switch_policy="redirect"),
        lambda: report("a", 88, f"{tag}-wait", switch_policy="wait", wait_timeout_ms=8000),
    ]
    results, errors = parallel(jobs)
    c.check(errors[0] is None and errors[1] is None, "冒烟：并发上报无异常")
    c.check(results[0][0] == 201 and results[0][1].get("routed_to") == "b", "冒烟：redirect 转 B")
    c.check(results[1][0] == 201 and results[1][1].get("routed_to") == "a", "冒烟：故障回滚后 wait 改投 A")

    deadline = time.time() + 25
    op = None
    while time.time() < deadline:
        _, data = http("GET", base, "/api/ops")
        op = next((o for o in data["ops"] if o["id"] == op_id), None)
        if op and op["phase"] in ("completed", "failed"):
            break
        time.sleep(0.2)
    c.check(op and op["phase"] == "failed", "冒烟：注入合并故障后操作 failed 并回滚")
    _, q = http("GET", base, f"/api/totals?artifact={art}")
    c.check(q["total_bytes"] == 465 and q["unique_events"] == 4,
            f"冒烟：失败后总量=465/4（100+200+77+88，实际 {q['total_bytes']}/{q['unique_events']}）")
    print("  在线冒烟完成。注意：移库+重启验证请使用默认自托管模式（脚本会拉起子进程）。")


# ------------------------------------------------------------------- main


def run_self_hosted() -> int:
    if "flask" not in __import__("sys").modules:
        try:
            import flask  # noqa: F401
        except ImportError:
            print("当前 Python 缺少 Flask。请使用安装了依赖的解释器，例如：")
            print("  /tmp/drillvenv/bin/python scripts/self_test.py")
            print("或在容器内 / 先 pip install -r requirements.txt")
            return 2

    total_fail = 0
    total_pass = 0
    scenarios = [
        ("basic", scenario_basic, {}),
        ("switch-success", scenario_switch_success, {}),
        ("failure-rollback", scenario_failure, {}),
        ("abort-window", scenario_abort_window, {}),
        # 合并提交前保持 2s，给“合并期间刷新卡片”的轮询留出确定性窗口。
        ("cutover-retry", scenario_cutover_retry,
         {"env_extra": {"DRILL_MERGE_HOLD_MS": "2000"}}),
        # 预置旧 schema 数据卷，验证首次补齐 / 重启持久 / 重置空账。
        ("legacy-volume", scenario_legacy_stats, {"legacy_volumes": True}),
    ]
    for name, fn, server_kwargs in scenarios:
        c = Checker(name)
        s = Server(name, **server_kwargs)
        try:
            fn(s, c)
        except Exception as exc:  # noqa: BLE001
            c.failures.append(f"场景异常中断：{type(exc).__name__}: {exc}")
            print(f"  \033[31mSCENARIO ERROR\033[0m  {type(exc).__name__}: {exc}")
            log = s.log_path.read_text(errors="replace")[-3000:] if s.log_path.exists() else ""
            print("  --- 服务器日志尾部 ---")
            print("\n".join("  | " + line for line in log.splitlines()[-40:]))
        finally:
            s.cleanup()
        total_fail += len(c.failures)
        total_pass += c.passes
        print(f"[{name}] 通过 {c.passes} 项，失败 {len(c.failures)} 项")

    print("\n" + "=" * 68)
    print(f"自测汇总：断言通过 {total_pass}，失败 {total_fail}")
    if total_fail:
        print("存在失败项，请检查上方 FAIL 与服务器日志。")
        return 1
    print("全部自测通过 ✅（含交错切换、退役失败回滚、移库与真实重启持久化）")
    return 0


def main() -> int:
    if "--base-url" in sys.argv:
        base = sys.argv[sys.argv.index("--base-url") + 1].rstrip("/")
        c = Checker("online-smoke")
        try:
            smoke_against(base, c)
        except Exception as exc:  # noqa: BLE001
            print(f"冒烟异常：{type(exc).__name__}: {exc}")
            return 1
        print(f"\n在线冒烟汇总：通过 {c.passes}，失败 {len(c.failures)}")
        return 1 if c.failures else 0
    return run_self_hosted()


if __name__ == "__main__":
    raise SystemExit(main())
