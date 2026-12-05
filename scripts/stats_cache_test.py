#!/usr/bin/env python3
"""分片卡片持久计数（shard_stats）专项自测 —— 仅依赖标准库 + drill 包。

覆盖任务要求的三个关键自测点（存储层确定性验证）：

1. 旧数据卷重启：手工构造只有 ``increments``（旧 schema、无 ``shard_stats``）
   的分片库 -> ``init_all`` 首次接入一次性 backfill -> 新建 ShardStore 模拟
   进程重启，计数行直接读取、``stats_scans`` 为 0（不再扫台账）；
2. 合并期间刷新：用 ``hold_before_commit`` 把合并事务卡在“已写入计数、
   尚未提交”的窗口，另一线程调用 ``ShardDB.stats()``（即 /api/state 卡片
   的数据源）必须立刻读到旧的已提交值；放行提交后才读到新值；
3. 故障重试：``fault="merge"`` 回滚后计数不变；成功合并后再次合并（重试）
   对同号记录全部 INSERT OR IGNORE 跳过，inserted=0、卡片计数不加。

另附大台账（10 万行）下“旧全量聚合扫描 vs 新计数行读取”的耗时对比。

退出码 0 表示全部通过。运行：

    PYTHONPATH=<含 flask 的目录> python3 scripts/stats_cache_test.py
    # 或在已 pip install -r requirements.txt 的环境中：
    python3 scripts/stats_cache_test.py
"""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from drill.config import Config  # noqa: E402
from drill.errors import RetirementFault  # noqa: E402
from drill.retirement import RetirementManager  # noqa: E402
from drill.storage import Coordinator, ShardDB, ShardStore  # noqa: E402


class Checker:
    def __init__(self, name: str):
        self.name = name
        self.passes = 0
        self.failures: list[str] = []

    def check(self, cond: bool, msg: str) -> bool:
        if cond:
            self.passes += 1
            print(f"  \033[32mPASS\033[0m  {msg}")
        else:
            self.failures.append(msg)
            print(f"  \033[31mFAIL\033[0m  {msg}")
        return bool(cond)

    def require(self, cond: bool, msg: str) -> None:
        if not self.check(cond, msg):
            raise AssertionError(msg)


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


def make_legacy_shard(path: Path, rows: list[tuple]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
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


def ledger_aggregate(path: Path) -> tuple[int, int]:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
    try:
        row = con.execute(
            "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM increments"
        ).fetchone()
        return int(row[0]), int(row[1])
    finally:
        con.close()


def stats_row(path: Path) -> tuple[int, int, str]:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
    try:
        row = con.execute(
            "SELECT events, total_bytes, source FROM shard_stats WHERE id = 1"
        ).fetchone()
        return int(row[0]), int(row[1]), str(row[2])
    finally:
        con.close()


def section_legacy_restart(c: Checker) -> Path:
    print("\n=== 专项 1：旧数据卷首次接入补齐 + 重启不重扫 + 重置空账 ===")
    d = Path(tempfile.mkdtemp(prefix="drill-stats-legacy-", dir="/tmp"))
    make_legacy_shard(
        d / "shard_a.db",
        [
            ("old-a1", "art", 100, "", "", "a", "2026-11-01T00:00:00Z"),
            ("old-a2", "art", 200, "", "", "a", "2026-11-02T00:00:00Z"),
            ("old-a3", "art", 300, "", "", "a", "2026-11-03T00:00:00Z"),
        ],
    )
    make_legacy_shard(
        d / "shard_b.db",
        [
            ("old-b1", "art", 1000, "", "", "b", "2026-11-01T01:00:00Z"),
            ("old-b2", "art", 2000, "", "", "b", "2026-11-02T01:00:00Z"),
        ],
    )

    # 首次接入：应用启动等价路径（ShardStore.init_all -> init_schema -> 补齐）。
    store = ShardStore(d)
    store.init_all()
    sa, sb = store.shards["a"], store.shards["b"]
    sta, stb = sa.stats(), sb.stats()
    c.require(
        (sta["events"], sta["total_bytes"], sta["stats_source"]) == (3, 600, "backfill"),
        f"旧卷 A 首次 stats() 即返回补齐值 3/600/backfill（实际 {sta}）",
    )
    c.check(
        (stb["events"], stb["total_bytes"], stb["stats_source"]) == (2, 3000, "backfill"),
        f"旧卷 B 首次 stats() 返回 2/3000/backfill（实际 {stb['events']}/{stb['total_bytes']}/{stb['stats_source']}）",
    )
    c.check(sa.stats_scans == 1 and sb.stats_scans == 1,
            f"每个旧卷只发生 1 次全量补齐扫描（A scans={sa.stats_scans}, B scans={sb.stats_scans}）")

    # 卡片每 1.5s 刷新一次：反复读取计数行，不再触发扫描。
    for _ in range(20):
        sa.stats()
        sb.stats()
    c.check(sa.stats_scans == 1 and sb.stats_scans == 1, "连续 20 轮刷新后补齐扫描次数仍为 1")
    c.check(stats_row(d / "shard_a.db") == (3, 600, "backfill"), "shard_a.db 的 shard_stats 已持久化为 3/600/backfill")
    c.check(stats_row(d / "shard_b.db") == (2, 3000, "backfill"), "shard_b.db 的 shard_stats 已持久化为 2/3000/backfill")

    # 模拟进程重启：全新 ShardStore/Manager 打开同一数据卷。
    store2 = ShardStore(d)
    cfg = Config(data_dir=d, host="127.0.0.1", port=0)
    coord = Coordinator(cfg.coordinator_db)
    manager = RetirementManager(store2, coord, cfg)
    manager.bootstrap()
    sa2 = store2.shards["a"]
    sta2 = sa2.stats()
    c.check(
        (sta2["events"], sta2["total_bytes"], sta2["stats_source"]) == (3, 600, "backfill"),
        f"重启后 A 计数直接读持久行=3/600（实际 {sta2['events']}/{sta2['total_bytes']}/{sta2['stats_source']}）",
    )
    c.check(sa2.stats_scans == 0, f"重启后的新实例不做任何台账扫描（scans={sa2.stats_scans}）")
    snap = manager.snapshot()
    ca = next(x for x in snap["shards"] if x["name"] == "a")
    cb = next(x for x in snap["shards"] if x["name"] == "b")
    c.check((ca["events"], ca["total_bytes"]) == (3, 600), "manager.snapshot() 卡片 A 与计数行一致")
    c.check((cb["events"], cb["total_bytes"]) == (2, 3000), "manager.snapshot() 卡片 B 与计数行一致")

    # 重启后新上报：计数与台账同事务递增。
    outcome, _ = sa2.insert("old-new-1", "art", 50, entry="a")
    c.check(outcome == "inserted", "重启后新事件插入成功")
    sta3 = sa2.stats()
    c.check((sta3["events"], sta3["total_bytes"]) == (4, 650),
            f"新上报后 A 卡片计数=4/650（实际 {sta3['events']}/{sta3['total_bytes']}）")
    c.check(stats_row(d / "shard_a.db")[:2] == (4, 650)
            and ledger_aggregate(d / "shard_a.db") == (4, 650),
            "shard_stats 与 increments 台账聚合在重启+写入后仍完全一致")

    # 重置：删除运行期库后重建空账，卡片从 0 起算。
    store2.reset_files()
    store2.init_all()
    sa4 = store2.shards["a"].stats()
    sb4 = store2.shards["b"].stats()
    c.check((sa4["exists"], sa4["events"], sa4["total_bytes"], sa4["stats_source"])
            == (True, 0, 0, "initialized"),
            f"重置重建后 A 为空账 0/0/initialized（实际 {sa4}）")
    c.check((sb4["events"], sb4["total_bytes"]) == (0, 0), "重置重建后 B 为空账 0/0")
    return d


def section_merge_inflight_and_retry(c: Checker) -> None:
    print("\n=== 专项 2：合并未提交时刷新见已提交值 / 回滚不计 / 重试跳过同号 ===")
    d = Path(tempfile.mkdtemp(prefix="drill-stats-merge-", dir="/tmp"))
    store = ShardStore(d)
    store.init_all()
    a, b = store.shards["a"], store.shards["b"]
    a.insert("m-a1", "cut", 100)
    a.insert("m-a2", "cut", 200)
    b.insert("m-b1", "cut", 50)
    c.require(b.stats()["total_bytes"] == 50 and b.stats()["events"] == 1, "基线 B=1/50")

    # --- 合并事务卡在提交前 ---
    entered = threading.Event()
    release = threading.Event()
    box: dict = {}

    def hold() -> None:
        entered.set()
        if not release.wait(timeout=15):
            raise RuntimeError("hold 放行超时")

    def do_merge() -> None:
        try:
            box["info"] = b.merge_from(a, hold_before_commit=hold)
        except Exception as exc:  # noqa: BLE001
            box["error"] = exc

    worker = threading.Thread(target=do_merge, name="merge-hold-test", daemon=True)
    worker.start()
    c.require(entered.wait(timeout=5), "合并线程已进入提交前保持点（事务未提交）")

    t0 = time.perf_counter()
    live = b.stats()
    elapsed = time.perf_counter() - t0
    c.check((live["events"], live["total_bytes"]) == (1, 50),
            f"合并未提交期间卡片读取仍为已提交值 B=1/50（实际 {live['events']}/{live['total_bytes']}）")
    c.check(elapsed < 3.0, f"未提交的合并写事务没有阻塞卡片刷新（stats 耗时 {elapsed*1000:.1f}ms）")
    # A 侧卡片同样不受影响。
    la = a.stats()
    c.check((la["events"], la["total_bytes"]) == (2, 300), "合并期间源库 A 卡片=2/300 不变")

    release.set()
    worker.join(timeout=15)
    c.check(not worker.is_alive() and "error" not in box,
            f"合并放行后正常提交（box={ {k: str(v) for k, v in box.items()} }）")
    info = box.get("info") or {}
    c.check(info.get("source_events") == 2 and info.get("inserted") == 2
            and info.get("inserted_bytes") == 300,
            f"首次合并实际插入 2 条/300B（merge={info}）")
    after = b.stats()
    c.check((after["events"], after["total_bytes"]) == (3, 350),
            f"合并提交后 B 卡片=3/350（50 自有 + 300 合并；实际 {after['events']}/{after['total_bytes']}）")

    # --- 重试同一合并：同号全部跳过，计数不加 ---
    info2 = b.merge_from(a)
    c.check(info2.get("inserted") == 0 and info2.get("inserted_bytes") == 0
            and info2.get("source_events") == 2,
            f"重试合并跳过全部同号记录（merge={info2}）")
    again = b.stats()
    c.check((again["events"], again["total_bytes"]) == (3, 350),
            f"重试跳过后 B 卡片仍为 3/350，同号记录不加数（实际 {again['events']}/{again['total_bytes']}）")

    # --- 合并故障回滚：计数随事务撤销 ---
    d2 = Path(tempfile.mkdtemp(prefix="drill-stats-rollback-", dir="/tmp"))
    store2 = ShardStore(d2)
    store2.init_all()
    a2, b2 = store2.shards["a"], store2.shards["b"]
    a2.insert("r-a1", "cut", 100)
    a2.insert("r-a2", "cut", 200)
    b2.insert("r-b1", "cut", 50)
    rolled_back = False
    try:
        b2.merge_from(a2, fault="merge")
    except RetirementFault:
        rolled_back = True
    c.check(rolled_back, "fault=merge 按预期抛出 RetirementFault")
    rb = b2.stats()
    c.check((rb["events"], rb["total_bytes"]) == (1, 50),
            f"合并回滚后 B 卡片计数撤销为 1/50（实际 {rb['events']}/{rb['total_bytes']}）")
    c.check(stats_row(d2 / "shard_b.db") == (1, 50, "initialized"),
            "回滚后 shard_stats 行恢复为合并前值")
    c.check(ledger_aggregate(d2 / "shard_b.db") == (1, 50),
            "回滚后 increments 台账也只有原有 1 条/50B")


def section_benchmark(c: Checker) -> None:
    print("\n=== 专项 3：10 万行台账下 旧全量扫描 vs 持久计数读取 ===")
    d = Path(tempfile.mkdtemp(prefix="drill-stats-bench-", dir="/tmp"))
    path = d / "shard_bench.db"
    n_rows = 100_000
    con = sqlite3.connect(str(path), timeout=30)
    try:
        con.executescript(_LEGACY_SCHEMA)
        con.executemany(
            "INSERT INTO increments "
            "(event_id, artifact, bytes, note, client_ts, entry, created_at) "
            "VALUES (?, 'bench-art', ?, '', '', 'a', ?)",
            [(f"evt-bench-{i:07d}", (i % 1000) + 1, f"2026-12-05T00:{i % 60:02d}:00Z")
             for i in range(n_rows)],
        )
        con.commit()
    finally:
        con.close()
    expected = ledger_aggregate(path)
    c.require(expected[0] == n_rows, f"基准台账写入 {n_rows} 行（聚合 {expected}）")

    # 旧刷新路径：每次卡片刷新都开连接做 COUNT+SUM 全量扫描。
    def old_style_scan() -> tuple[int, int]:
        conn = sqlite3.connect(str(path), timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=10000")
            conn.execute("PRAGMA synchronous=FULL")
            row = conn.execute(
                "SELECT COUNT(*) AS c, COALESCE(SUM(bytes), 0) AS b FROM increments"
            ).fetchone()
            _ = path.stat().st_size
            return int(row["c"]), int(row["b"])
        finally:
            conn.close()

    old_style_scan()  # 预热
    n_old = 10
    t0 = time.perf_counter()
    for _ in range(n_old):
        old_result = old_style_scan()
    old_avg_ms = (time.perf_counter() - t0) / n_old * 1000
    c.check(old_result == expected, "旧扫描路径结果正确")

    # 新路径：首次 init_schema 一次性补齐（backfill），之后 stats() 只读计数行。
    shard = ShardDB("bench", d)
    t0 = time.perf_counter()
    shard.init_schema()
    backfill_ms = (time.perf_counter() - t0) * 1000
    c.check(shard.stats_scans == 1, "基准旧卷首次接入恰好触发 1 次补齐扫描")
    first = shard.stats()
    c.check((first["events"], first["total_bytes"]) == expected
            and first["stats_source"] == "backfill",
            f"补齐计数与全量聚合一致：{first['events']}/{first['total_bytes']}")

    n_new = 200
    t0 = time.perf_counter()
    for _ in range(n_new):
        new_result = shard.stats()
    new_avg_ms = (time.perf_counter() - t0) / n_new * 1000
    c.check((new_result["events"], new_result["total_bytes"]) == expected, "新计数路径结果正确")

    speedup = old_avg_ms / max(new_avg_ms, 1e-9)
    print(f"  [bench] 旧 COUNT+SUM 全量扫描平均 {old_avg_ms:.2f} ms/次（{n_old} 次）")
    print(f"  [bench] 首次 backfill 一次性补齐 {backfill_ms:.2f} ms（仅 1 次）")
    print(f"  [bench] 新 shard_stats 计数读取平均 {new_avg_ms:.3f} ms/次（{n_new} 次）")
    print(f"  [bench] 卡片刷新读取提速约 {speedup:.1f}x（10 万行规模）")
    c.check(new_avg_ms < old_avg_ms * 0.25,
            f"计数行读取显著快于全量扫描（新 {new_avg_ms:.2f}ms vs 旧 {old_avg_ms:.2f}ms）")
    c.check(new_avg_ms < 20.0, f"单次卡片计数读取 < 20ms（实际 {new_avg_ms:.2f}ms）")


def main() -> int:
    c = Checker("stats-cache")
    try:
        section_legacy_restart(c)
        section_merge_inflight_and_retry(c)
        section_benchmark(c)
    except Exception as exc:  # noqa: BLE001
        c.failures.append(f"专项异常中断：{type(exc).__name__}: {exc}")
        print(f"\n\033[31mSECTION ERROR\033[0m {type(exc).__name__}: {exc}")
    print("\n" + "=" * 68)
    print(f"计数专项汇总：通过 {c.passes}，失败 {len(c.failures)}")
    if c.failures:
        for f in c.failures:
            print(f"  - {f}")
        return 1
    print("计数专项全部通过 ✅（旧卷补齐/重启免扫、合并期间已提交可读、回滚不计、重试跳过不加数、性能提升）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
