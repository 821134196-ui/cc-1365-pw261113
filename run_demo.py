"""端到端演示：一条持久桥接通道在各种故障下的行为。

场景顺序：
  1. 正常投递：目标落盘、源游标推进、窗口回收
  2. 目标接收成功但回执丢失：凭持久窗口重传
  3. 桥接进程崩溃（窗口落盘后、发送前）：新进程从窗口恢复
  4. 断开桥接、重建订阅：从 cursor+1 重放，不重复不丢失
  5. 原批次拆开发送：对比整批去重 / 事件去重的恢复结果
"""

import shutil
import tempfile
from pathlib import Path

from bridge.bridge import Bridge
from bridge.source import SourceBroker
from bridge.target import TargetBroker


def hr(title):
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


def show_state(tag, br, target):
    print(f"  [{tag}] 游标 seq={br.cursor:<3} 窗口条目={len(br.window):<2} "
          f"目标事件={len(target.all_events()):<3} "
          f"目标索引={target.dedup.name}:{target.dedup.entries}")


def main():
    root = Path(tempfile.mkdtemp(prefix="bridge-demo-"))
    print(f"演示数据目录: {root}")
    src_dir, tgt_dir, br_dir = root / "source", root / "target", root / "bridge"
    for d in (src_dir, tgt_dir, br_dir):
        d.mkdir()

    source = SourceBroker(str(src_dir))
    source.start()
    target = TargetBroker(str(tgt_dir), dedup_mode="event")
    target.start()

    # ---------- 场景 1：正常投递 ----------
    hr("场景 1：正常批次投递 —— 目标落盘、游标推进、窗口回收")
    source.publish_batch("b1", "orders",
                         [{"event_id": "e1", "v": 1}, {"event_id": "e2", "v": 2}])
    source.publish_batch("b2", "orders",
                         [{"event_id": "e3", "v": 3}, {"event_id": "e4", "v": 4}])
    br = Bridge(str(br_dir), source.address, target.address)
    br.run_until_idle()
    show_state("投递后", br, target)
    print(f"  磁盘文件: {sorted(p.name for p in br_dir.iterdir())}，"
          f"WAL 记录数={len(target.wal.records)}")

    # ---------- 场景 2：回执丢失 ----------
    hr("场景 2：目标落盘成功但回执丢失 —— 只能凭持久信息重传")
    source.publish_batch("b3", "orders",
                         [{"event_id": "e5", "v": 5}, {"event_id": "e6", "v": 6}])
    br = Bridge(str(br_dir), source.address, target.address,
                fault_stop_on_disconnect=True)
    target.acks_to_drop = 1
    br.run_until_idle()
    show_state("桥接'死亡'后", br, target)
    print("  -> 事件 e5/e6 已在目标 WAL，但桥接没收到回执，窗口条目保留、游标不动")

    br2 = Bridge(str(br_dir), source.address, target.address)
    br2.run_until_idle()
    show_state("新进程重传后", br2, target)
    print(f"  -> 目标事件去重拦截重复 {br2.stats['ack_duplicate_events']} 个，"
          f"无重复落盘，游标推进到 {br2.cursor}")

    # ---------- 场景 3：桥接崩溃 ----------
    hr("场景 3：桥接在窗口登记落盘后、发送前崩溃")
    source.publish_batch("b4", "orders", [{"event_id": "e7", "v": 7}])
    br3 = Bridge(str(br_dir), source.address, target.address,
                 fault_stop_after_persist=True)
    br3.run_until_idle()
    show_state("崩溃现场", br3, target)
    print("  -> window.json 里有未确认条目，目标端没有 e7")
    br4 = Bridge(str(br_dir), source.address, target.address)
    br4.run_until_idle()
    show_state("新进程恢复后", br4, target)

    # ---------- 场景 4：断开重建订阅 ----------
    hr("场景 4：断开桥接后重建订阅 —— 从 cursor+1 重放")
    source.publish_batch("b5", "orders", [{"event_id": "e8", "v": 8}])
    br5 = Bridge(str(br_dir), source.address, target.address)
    br5.run_until_idle()
    show_state("重建订阅后", br5, target)
    print(f"  -> 源端重放从 seq={br4.cursor + 1} 开始（新游标 {br5.cursor}），旧批次不重复投递")

    # ---------- 场景 5：拆批 + 两种去重对比 ----------
    hr("场景 5：原批次拆开发送（新交付 ID）—— 两种去重策略对比")
    for mode in ("batch", "event"):
        sub = root / f"t5-{mode}"
        (sub / "src").mkdir(parents=True)
        (sub / "tgt").mkdir()
        (sub / "br").mkdir()
        s = SourceBroker(str(sub / "src"))
        s.start()
        t = TargetBroker(str(sub / "tgt"), dedup_mode=mode)
        t.start()
        s.publish_batch("B", "orders", [{"event_id": f"x{i}"} for i in range(5)])

        first = Bridge(str(sub / "br"), s.address, t.address,
                       split_sending=True, split_size=3,
                       fault_stop_on_disconnect=True)
        t.acks_to_drop = 1
        first.run_until_idle()
        recovered = Bridge(str(sub / "br"), s.address, t.address,
                           split_sending=True, split_size=3,
                           fresh_id_on_retry=True)
        recovered.run_until_idle()
        ids = [e["event_id"] for e in t.all_events()]
        print(f"  {mode:>5} 去重：目标事件 {len(ids)} 个（唯一 {len(set(ids))} 个），"
              f"重复落盘 {len(ids) - len(set(ids))} 个，游标={recovered.cursor}")
        s.shutdown()
        t.shutdown()
    print("  -> 整批去重被新交付 ID 绕过；事件去重与请求形状无关，零重复")

    source.shutdown()
    target.shutdown()
    shutil.rmtree(root)
    print(f"\n演示完成，临时目录 {root} 已清理。")


if __name__ == "__main__":
    main()
