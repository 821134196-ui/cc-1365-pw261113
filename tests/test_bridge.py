"""持久桥接的端到端测试：正常投递、回执丢失、崩溃、断开重建订阅、拆批、重启。"""

import tempfile
import unittest
from pathlib import Path

from bridge.bridge import Bridge
from bridge.source import SourceBroker
from bridge.target import TargetBroker


class BridgeTestBase(unittest.TestCase):
    def setUp(self, dedup_mode="event"):
        self.tmp = tempfile.TemporaryDirectory()
        base = Path(self.tmp.name)
        self.src_dir, self.tgt_dir, self.br_dir = (
            base / "source", base / "target", base / "bridge")
        for d in (self.src_dir, self.tgt_dir, self.br_dir):
            d.mkdir()
        self.source = SourceBroker(str(self.src_dir))
        self.source.start()
        self.dedup_mode = dedup_mode
        self.target = TargetBroker(str(self.tgt_dir), dedup_mode=dedup_mode)
        self.target.start()

    def tearDown(self):
        self.source.shutdown()
        self.target.shutdown()
        self.tmp.cleanup()

    def new_bridge(self, **kw):
        return Bridge(str(self.br_dir), self.source.address, self.target.address, **kw)

    def publish(self, batch_id, n):
        payloads = [{"event_id": f"e-{batch_id}-{i}", "v": i} for i in range(n)]
        return self.source.publish_batch(batch_id, "orders", payloads)

    def delivered_ids(self):
        return [e["event_id"] for e in self.target.all_events()]


class TestHappyPath(BridgeTestBase):
    def setUp(self):
        super().setUp(dedup_mode="event")

    def test_normal_delivery_and_cursor_advance(self):
        self.publish("b1", 4)
        self.publish("b2", 3)
        br = self.new_bridge()
        br.run_until_idle()

        self.assertEqual(len(self.delivered_ids()), 7)
        self.assertEqual(br.cursor, 7)               # 游标推进到最后一个 seq
        self.assertEqual(br.window, [])              # 窗口全部回收
        # 状态文件真的在磁盘上
        self.assertTrue((Path(self.br_dir) / "cursor.json").exists())
        self.assertTrue((Path(self.br_dir) / "window.json").exists())


class TestAckLost(BridgeTestBase):
    def test_event_dedup_ack_loss_causes_no_duplicates(self):
        self.setUp_dedup("event")
        self.publish("b1", 5)
        br = self.new_bridge(fault_stop_on_disconnect=True)
        # 落盘成功但回执被吞：窗口里条目保持未确认，桥接进程停止
        self.target.acks_to_drop = 1
        br.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 5)     # 事件已落盘
        self.assertEqual(br.cursor, 0)                     # 没收到回执，游标不动
        self.assertEqual(len(br.window), 1)
        self.assertFalse(br.window[0]["acked"])

        # 新桥接进程只能凭持久窗口重传；事件去重识别出 5 个重复
        br2 = self.new_bridge()
        br2.run_until_idle()
        self.assertEqual(self.delivered_ids(),
                         [f"e-b1-{i}" for i in range(5)])  # 无重复
        self.assertEqual(br2.cursor, 5)
        self.assertEqual(br2.stats["ack_duplicate_events"], 5)

    def setUp_dedup(self, mode):
        # 重新按指定去重模式搭建目标端
        self.target.shutdown()
        self.target = TargetBroker(str(self.tgt_dir), dedup_mode=mode)
        self.target.start()

    def test_batch_dedup_same_id_retry_is_safe(self):
        self.setUp_dedup("batch")
        self.publish("b1", 5)
        br = self.new_bridge(fault_stop_on_disconnect=True)
        self.target.acks_to_drop = 1
        br.run_until_idle()
        # 同一 delivery_id 原样重传：整批去重也能挡住
        br2 = self.new_bridge()
        br2.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 5)
        self.assertEqual(br2.cursor, 5)


class TestCrashRestart(BridgeTestBase):
    def setUp(self):
        super().setUp(dedup_mode="event")

    def test_crash_after_window_persist_before_send(self):
        self.publish("b1", 4)
        br = self.new_bridge(fault_stop_after_persist=True)
        br.run_until_idle()
        # 窗口已落盘、未发送：目标端没有事件，桥接游标为 0
        self.assertEqual(self.delivered_ids(), [])
        self.assertEqual(len(br.window), 1)

        # 全新桥接进程（同状态目录）：凭窗口完成重传
        br2 = self.new_bridge()
        br2.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 4)
        self.assertEqual(br2.cursor, 4)
        self.assertEqual(br2.window, [])

    def test_crash_after_ack_lost_then_restart(self):
        self.publish("b1", 4)
        self.publish("b2", 4)
        br = self.new_bridge(fault_stop_on_disconnect=True)
        self.target.acks_to_drop = 1   # 第一批落盘但回执丢失
        br.run_until_idle()
        self.assertEqual(br.cursor, 0)
        self.assertEqual(len(br.window), 1)  # 只有第一批登记过，第二批尚未读到

        br2 = self.new_bridge()
        br2.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 8)   # 无重复、无丢失
        self.assertEqual(br2.cursor, 8)
        self.assertEqual(br2.window, [])


class TestDisconnectAndRebuildSubscribe(BridgeTestBase):
    def setUp(self):
        super().setUp(dedup_mode="event")

    def test_reconnect_replays_from_cursor_plus_one(self):
        self.publish("b1", 4)
        br = self.new_bridge()
        br.run_until_idle()
        self.assertEqual(br.cursor, 4)

        # 断开后源端新增批次；重建订阅应从 seq=5 开始，不重复投递旧批次
        self.publish("b2", 4)
        br2 = self.new_bridge()
        br2.run_until_idle()
        self.assertEqual(br2.cursor, 8)
        self.assertEqual(len(self.delivered_ids()), 8)


class TestSplitSending(BridgeTestBase):
    def test_event_dedup_safe_under_split_redelivery(self):
        self.setUp_dedup("event")
        self.publish("b1", 5)
        # 拆成 3+2 两个分片发送；第一个分片回执丢失后桥接停止
        br = self.new_bridge(split_sending=True, split_size=3,
                             fault_stop_on_disconnect=True)
        self.target.acks_to_drop = 1
        br.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 3)   # 只有第一个分片落盘

        # 恢复时把原批次重新拆开，且用全新交付 ID 发送（新请求身份）
        br2 = self.new_bridge(split_sending=True, split_size=3,
                              fresh_id_on_retry=True)
        br2.run_until_idle()
        # 事件级去重只认 event_id：重传分片被精确识别，最终恰好 5 个事件
        self.assertEqual(sorted(self.delivered_ids()),
                         sorted(f"e-b1-{i}" for i in range(5)))
        self.assertEqual(br2.cursor, 5)

    def test_batch_dedup_fails_under_split_redelivery(self):
        self.setUp_dedup("batch")
        self.publish("b1", 5)
        br = self.new_bridge(split_sending=True, split_size=3,
                             fault_stop_on_disconnect=True)
        self.target.acks_to_drop = 1
        br.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 3)

        br2 = self.new_bridge(split_sending=True, split_size=3,
                              fresh_id_on_retry=True)
        br2.run_until_idle()
        # 整批索引按 delivery_id 去重：新分片 ID 全部未见过，
        # 已落盘的 3 个事件随重传被整体重复落盘（5 -> 8）
        self.assertEqual(len(self.delivered_ids()), 8)   # 3（首次）+ 5（重传）
        self.assertEqual(br2.cursor, 5)                  # 游标仍正确，重复发生在目标端

    def setUp_dedup(self, mode):
        self.target.shutdown()
        self.target = TargetBroker(str(self.tgt_dir), dedup_mode=mode)
        self.target.start()


class TestTargetRestart(BridgeTestBase):
    def setUp(self):
        super().setUp(dedup_mode="event")

    def test_target_rebuilds_dedup_index_from_wal(self):
        self.publish("b1", 4)
        br = self.new_bridge()
        br.run_until_idle()

        # 目标代理进程重启：WAL 重放重建去重索引
        self.target.shutdown()
        self.target = TargetBroker(str(self.tgt_dir), dedup_mode="event")
        self.target.start()
        self.assertEqual(self.target.dedup.entries, 4)

        # 桥接重传同批（模拟回执丢失后的恢复），目标仍能去重
        br2 = self.new_bridge(fault_stop_on_disconnect=True)
        self.target.acks_to_drop = 1
        self.publish("b2", 2)
        br2.run_until_idle()
        br3 = self.new_bridge()
        br3.run_until_idle()
        self.assertEqual(len(self.delivered_ids()), 6)
        self.assertEqual(br3.cursor, 6)


class TestThreadedPump(BridgeTestBase):
    def setUp(self):
        super().setUp(dedup_mode="event")

    def _wait_cursor(self, br, expected, timeout=5.0):
        import time
        deadline = time.time() + timeout
        while time.time() < deadline and br.cursor < expected:
            time.sleep(0.05)
        self.assertEqual(br.cursor, expected)

    def test_background_pump_reconnects_after_ack_loss(self):
        br = self.new_bridge()
        br.start()
        self.publish("b1", 3)
        self._wait_cursor(br, 3)

        # 回执丢失：后台泵自动重连并凭窗口重传
        self.target.acks_to_drop = 1
        self.publish("b2", 3)
        self._wait_cursor(br, 6)
        self.assertEqual(len(self.delivered_ids()), 6)
        self.assertGreaterEqual(br.stats["reconnects"], 1)
        br.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
