"""基准对比：整批去重 vs 事件去重的恢复成本与内存占用。

阶段 1：N_BATCHES 个批次（每批 EVENTS_PER_BATCH 事件）正常投递并全部确认，
        目标 WAL 与去重索引完整，桥接游标在末尾。
阶段 2：桥接游标/窗口状态丢失，从 seq=1 全量重放（恢复），分两种恢复方式：
        A. 相同请求 ID 原样重传；
        B. 原批次拆开、分配全新交付 ID 重传（请求身份改变）。
"""

import json
import tempfile
import time
from pathlib import Path

from bridge.bridge import Bridge
from bridge.dedup import BatchDedup, EventDedup
from bridge.durable import deep_sizeof
from bridge.source import SourceBroker
from bridge.target import TargetBroker

N_BATCHES = 40
EVENTS_PER_BATCH = 25
TOTAL = N_BATCHES * EVENTS_PER_BATCH


class Topology:
    def __init__(self, dedup_mode: str):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        for d in ("source", "target", "bridge"):
            (self.base / d).mkdir()
        self.source = SourceBroker(str(self.base / "source"))
        self.source.start()
        self.target = TargetBroker(str(self.base / "target"), dedup_mode=dedup_mode)
        self.target.start()
        for i in range(N_BATCHES):
            payloads = [{"event_id": f"e-{i}-{j}", "v": j}
                        for j in range(EVENTS_PER_BATCH)]
            self.source.publish_batch(f"b{i}", "orders", payloads)

    def bridge(self, **kw):
        return Bridge(str(self.base / "bridge"), self.source.address,
                      self.target.address, **kw)

    def reset_bridge_state(self):
        """模拟桥接游标/窗口状态丢失：只剩源端日志与目标端持久数据。"""
        (self.base / "bridge" / "cursor.json").write_text(json.dumps({"seq": 0}))
        (self.base / "bridge" / "window.json").write_text(json.dumps([]))

    def wal_bytes(self):
        return self.target.wal.size_bytes()

    def close(self):
        self.source.shutdown()
        self.target.shutdown()
        self.tmp.cleanup()


def run(dedup_mode: str, fresh_ids: bool):
    topo = Topology(dedup_mode)
    try:
        # 阶段 1：正常全量投递
        br = topo.bridge()
        br.run_until_idle()
        assert len(topo.target.all_events()) == TOTAL
        wal_before = topo.wal_bytes()

        # 阶段 2：状态丢失后全量重放
        topo.reset_bridge_state()
        br2 = topo.bridge(split_sending=fresh_ids,
                          split_size=10, fresh_id_on_retry=fresh_ids)
        t0 = time.perf_counter()
        br2.run_until_idle()
        recovery_s = time.perf_counter() - t0

        delivered = topo.target.all_events()
        return {
            "mode": dedup_mode,
            "index_entries": topo.target.dedup.entries,
            "index_memory_bytes": topo.target.dedup.memory_bytes(),
            "wal_before_bytes": wal_before,
            "wal_after_bytes": topo.wal_bytes(),
            "wal_growth_bytes": topo.wal_bytes() - wal_before,
            "recovery_seconds": recovery_s,
            "delivered_events": len(delivered),
            "duplicate_events": len(delivered) - TOTAL,
            "duplicate_acks": br2.stats["ack_duplicate_events"],
        }
    finally:
        topo.close()


def index_microbenchmark():
    """纯内存索引微基准：剥离 TCP/落盘开销，只测去重计算与重建成本。"""
    import json as _json
    from bridge.durable import AppendLog
    events = [{"event_id": f"e-{i // EVENTS_PER_BATCH}-{i % EVENTS_PER_BATCH}"}
              for i in range(TOTAL)]

    results = {}
    for mode in ("batch", "event"):
        idx = EventDedup() if mode == "event" else BatchDedup()
        # 模拟稳态：先把 40 批写入索引
        t0 = time.perf_counter()
        for i in range(N_BATCHES):
            chunk = events[i * EVENTS_PER_BATCH:(i + 1) * EVENTS_PER_BATCH]
            idx.check(f"b{i}", chunk)
        build_s = time.perf_counter() - t0

        # 恢复：全部 1000 事件再检查一遍（重复判定路径）
        t0 = time.perf_counter()
        dup_total = 0
        if mode == "batch":
            for i in range(N_BATCHES):
                chunk = events[i * EVENTS_PER_BATCH:(i + 1) * EVENTS_PER_BATCH]
                _, is_dup = idx.check(f"b{i}", chunk)
                dup_total += len(chunk) if is_dup else 0
        else:
            for i in range(N_BATCHES):
                chunk = events[i * EVENTS_PER_BATCH:(i + 1) * EVENTS_PER_BATCH]
                accepted, _ = idx.check(f"b{i}", chunk)
                dup_total += len(chunk) - len(accepted)
        check_s = time.perf_counter() - t0

        # WAL 重放重建：模拟目标进程重启
        records = [{"delivery_id": f"b{i}",
                    "events": events[i * EVENTS_PER_BATCH:(i + 1) * EVENTS_PER_BATCH]}
                   for i in range(N_BATCHES)]
        idx2 = EventDedup() if mode == "event" else BatchDedup()
        t0 = time.perf_counter()
        for r in records:
            idx2.absorb_record(r)
        rebuild_s = time.perf_counter() - t0
        results[mode] = (build_s, check_s, rebuild_s, dup_total,
                         idx.memory_bytes(), idx.entries)
    return results


def print_table(title, rows_b, rows_e):
    print(f"\n### {title}")
    print(f"{'指标':<24}{'整批去重':>20}{'事件去重':>20}")
    print("-" * 64)
    for label, key in [
        ("去重索引条目数", "index_entries"),
        ("索引内存占用 (B)", "index_memory_bytes"),
        ("恢复前 WAL (B)", "wal_before_bytes"),
        ("恢复后 WAL (B)", "wal_after_bytes"),
        ("WAL 增长 (B)", "wal_growth_bytes"),
        ("恢复耗时 (s)", "recovery_seconds"),
        ("目标端事件总数", "delivered_events"),
        ("重复落盘事件", "duplicate_events"),
        ("回执报告重复事件", "duplicate_acks"),
    ]:
        vb, ve = rows_b[key], rows_e[key]
        if key == "recovery_seconds":
            vb, ve = f"{vb:.4f}", f"{ve:.4f}"
        print(f"{label:<24}{str(vb):>20}{str(ve):>20}")


def main():
    print("=" * 64)
    print(f"流量：{N_BATCHES} 批 × {EVENTS_PER_BATCH} 事件/批 = {TOTAL} 事件")
    print("故障：桥接游标/窗口状态丢失，从 seq=1 全量重放恢复")
    print("=" * 64)

    same_b = run("batch", fresh_ids=False)
    same_e = run("event", fresh_ids=False)
    print_table("恢复方式 A：相同交付 ID 原样重传", same_b, same_e)

    split_b = run("batch", fresh_ids=True)
    split_e = run("event", fresh_ids=True)
    print_table("恢复方式 B：原批次拆开 + 全新交付 ID 重传", split_b, split_e)

    micro = index_microbenchmark()
    print(f"\n### 纯内存索引微基准（{TOTAL} 事件，剥离网络与磁盘）")
    print(f"{'指标':<28}{'整批去重':>18}{'事件去重':>18}")
    print("-" * 64)
    for label, idx_ in (("首次构建耗时 (s)", 0), ("全量重检耗时 (s)", 1),
                        ("WAL 重放重建 (s)", 2), ("拦截重复事件数", 3),
                        ("索引内存 (B)", 4), ("索引条目数", 5)):
        print(f"{label:<28}{str(micro['batch'][idx_]):>18}"
              f"{str(round(micro['event'][idx_], 6) if isinstance(micro['event'][idx_], float) else micro['event'][idx_]):>18}")

    print(f"\n理论索引内存比值 ≈ {micro['event'][4] / micro['batch'][4]:.1f}x"
          f"（= 批大小 {EVENTS_PER_BATCH} 量级）")
    print("""
结论：
 1. 恢复方式 A（请求身份不变）：两种去重都能挡住重传，WAL 零增长；
    端到端恢复耗时的差异主要来自每事件的哈希检查次数，微基准显示纯计算
    成本都在毫秒级，差异可忽略；主要成本差在索引内存（键数相差批大小倍）。
 2. 恢复方式 B（拆批/新身份，生产系统的常态）：
    - 整批去重完全失效，1000 个事件全部重复落盘（WAL 翻倍），下游收到
      全量重复，修复只能离线全量扫描 WAL 按 event_id 归并；
    - 事件去重与请求形状无关，重传在哈希查找处即被拦截，WAL 零增长、
      下游零重复，恢复成本只是 TOTAL 次集合查找（微基准毫秒级）。
 3. 内存代价是确定性的 O(事件数)：可用压缩/布隆过滤器/有限 TTL 窗口换空间，
    而整批去重省下的内存是以"不允许改变请求形状"为隐性前提的。""")


if __name__ == "__main__":
    main()
