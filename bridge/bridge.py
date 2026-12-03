"""桥接通道：源批次提交与目标交付之间的持久化、重连与窗口回收。

职责边界：
- 源端"批次提交"和目标端"交付落盘"是两个独立动作，中间可能发生任意崩溃；
- 发送前先把交付登记进 window.json（发送即留痕），收到回执才允许回收；
- cursor.json 记录连续确认前缀，重连时以 cursor+1 重建源端订阅；
- 目标回执丢失时，桥接没有别的依据，只能凭 window 里的持久在途信息重传，
  是否产生重复由目标端去重索引的粒度决定（见 dedup.py）。
"""

import threading

from .clients import SourceClient, TargetClient
from .durable import JsonState


class Bridge:
    def __init__(self, workdir: str, source_addr, target_addr, topic: str = "orders",
                 split_sending: bool = False, split_size: int = 2,
                 fault_stop_after_persist: bool = False,
                 fault_stop_on_disconnect: bool = False,
                 fresh_id_on_retry: bool = False):
        self.source_addr = source_addr
        self.target_addr = target_addr
        self.topic = topic
        self.split_sending = split_sending
        self.split_size = split_size
        # 重传时是否分配全新交付 ID（模拟"原批次拆开发送"后请求身份改变）
        self.fresh_id_on_retry = fresh_id_on_retry
        # 故障注入：窗口登记落盘后、实际发送前"崩溃"
        self.fault_stop_after_persist = fault_stop_after_persist
        # 故障注入：交付链路一中断就停泵（模拟进程被网络故障杀死），
        # 保留现场，由外部决定何时用新进程恢复
        self.fault_stop_on_disconnect = fault_stop_on_disconnect

        self.cursor_state = JsonState(f"{workdir}/cursor.json", {"seq": 0})
        self.window_state = JsonState(f"{workdir}/window.json", [])
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

        # 运行期观测指标
        self.stats = {"deliveries": 0, "retries": 0, "reconnects": 0,
                      "ack_duplicate_events": 0}
        self._crash_pending = False

    # ---------- 持久状态访问 ----------

    @property
    def cursor(self) -> int:
        return self.cursor_state.value["seq"]

    @property
    def window(self) -> list[dict]:
        return self.window_state.value

    def _save_window(self):
        self.window_state.write([dict(e) for e in self.window])

    # ---------- 线程生命周期 ----------

    def start(self):
        self._stop.clear()
        self._thread = threading.Thread(target=self._pump, name="bridge-pump", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)

    def run_until_idle(self, idle_rounds: int = 2, max_rounds: int = 200):
        """同步驱动泵直到连续若干轮没有任何动作（供测试与演示确定性使用）。

        保持长连接，源订阅在重放结束后返回 EOF 属于正常空闲，不算故障。
        """
        from .clients import SourceClient, TargetClient
        sub = SourceClient(*self.source_addr).subscribe(self.topic, self.cursor + 1)
        target = TargetClient(*self.target_addr)
        target.connect()
        rounds = 0
        quiet = 0
        try:
            while quiet < idle_rounds and rounds < max_rounds:
                rounds += 1
                try:
                    did_work = self._pump_round(sub, target)
                except StopIteration:
                    did_work = False  # 源订阅流 EOF：没有更多批次
                except (ConnectionError, OSError):
                    # 交付链路中断（典型：目标落盘后回执丢失）。窗口里的条目
                    # 保持未确认，重连后下一轮凭持久信息重传。
                    with self._lock:
                        self.stats["reconnects"] += 1
                    target.close()
                    if self.fault_stop_on_disconnect:
                        return  # 进程在此"死亡"，状态已全部在磁盘上
                    target = TargetClient(*self.target_addr)
                    target.connect()
                    did_work = True
                quiet = quiet + 1 if not did_work else 0
        finally:
            sub.close()
            target.close()

    # ---------- 主泵 ----------

    def _pump(self):
        sub = None
        target = None
        while not self._stop.is_set():
            try:
                if sub is None:
                    sub = SourceClient(*self.source_addr).subscribe(
                        self.topic, self.cursor + 1)
                if target is None:
                    target = TargetClient(*self.target_addr)
                    target.connect()
                try:
                    self._pump_round(sub, target)
                except StopIteration:
                    # 订阅流 EOF：关闭源订阅，下一轮用当前游标重新订阅
                    sub.close()
                    sub = None
                    self._stop.wait(0.1)
            except TimeoutError:
                continue  # 订阅上暂时没有新批次
            except (ConnectionError, OSError):
                with self._lock:
                    self.stats["reconnects"] += 1
                if sub is not None:
                    sub.close()
                if target is not None:
                    target.close()
                sub, target = None, None
                self._stop.wait(0.05)

    def _pump_round(self, sub=None, target=None) -> bool:
        """处理一个交付条目，返回本轮是否有动作。"""
        if self._crash_pending:
            return False  # 进程已"崩溃"，同步驱动应立刻退出
        own_conns = sub is None and target is None
        if own_conns:
            from .clients import SourceClient, TargetClient
            sub = SourceClient(*self.source_addr).subscribe(self.topic, self.cursor + 1)
            target = TargetClient(*self.target_addr)
            target.connect()
        try:
            entry = self._next_entry(sub)
            if self._crash_pending:
                return False  # 崩溃点：窗口已落盘，交付未发出
            if entry is None:
                return False
            self._send_entry(entry, target)
            return True
        finally:
            if own_conns:
                sub.close()
                target.close()

    def _next_entry(self, sub) -> dict | None:
        """优先消化窗口里的在途条目（崩溃/断连恢复），再取新批次。"""
        with self._lock:
            pending = [e for e in self.window if not e["acked"]]
        if pending:
            return min(pending, key=lambda e: e["first_seq"])

        try:
            batch = sub.read_batch()
        except TimeoutError:
            raise
        except ConnectionError:
            # 源端重放完历史后正常关闭订阅流
            raise StopIteration
        # 重连后的重放可能包含已回收/已登记的批次，过滤掉
        with self._lock:
            known = {e["batch_id"] for e in self.window}
        if batch["batch_id"] in known or batch["last_seq"] <= self.cursor:
            return {"skip": True}
        live_events = [e for e in batch["events"] if e["seq"] > self.cursor]
        if not live_events:
            return {"skip": True}
        entry = {
            "delivery_id": batch["batch_id"],
            "batch_id": batch["batch_id"],
            "first_seq": live_events[0]["seq"],
            "last_seq": live_events[-1]["seq"],
            "events": [{"event_id": e["event_id"], "seq": e["seq"], "payload": e["payload"]}
                       for e in live_events],
            "acked": False,
        }
        # 发送前先持久登记：崩溃重启后这条仍在窗口里，会被重传
        with self._lock:
            is_retry = bool(known) and any(  # 已知批次重放 -> 重传
                e["batch_id"] == entry["batch_id"] for e in self.window)
            self.window.append(entry)
            self._save_window()
        if self.fault_stop_after_persist:
            # 模拟进程崩溃：登记已落盘，交付尚未发出，泵立即停止
            self._stop.set()
            self._crash_pending = True
        if is_retry:
            self.stats["retries"] += 1
        return entry

    def _send_entry(self, entry: dict, target: TargetClient):
        if entry.get("skip"):
            return
        with self._lock:
            entry["attempts"] = entry.get("attempts", 0) + 1
            self._save_window()
        chunks = self._chunk(entry)
        for delivery_id, events in chunks:
            ack = target.deliver(delivery_id, events)  # 连接中断会抛 ConnectionError
            with self._lock:
                self.stats["deliveries"] += 1
                self.stats["ack_duplicate_events"] += ack.get("duplicates", 0)
        # 所有分片都拿到回执：标记并尝试回收连续前缀
        with self._lock:
            for e in self.window:
                if e["batch_id"] == entry["batch_id"]:
                    e["acked"] = True
            self._save_window()
            self._reclaim()

    def _chunk(self, entry: dict) -> list[tuple[str, list[dict]]]:
        events = entry["events"]
        # 重传轮次：窗口条目在本进程内发送过几次（用于区分新交付 ID）
        retry_tag = f"r{entry.get('attempts', 0)}" if entry.get("attempts") else ""
        if not self.split_sending or len(events) <= self.split_size:
            did = entry["delivery_id"]
            return [(f"{did}{retry_tag}" if self.fresh_id_on_retry else did, events)]
        out = []
        for i in range(0, len(events), self.split_size):
            base = f"{entry['batch_id']}#c{i // self.split_size}"
            did = f"{base}{retry_tag}" if self.fresh_id_on_retry else base
            out.append((did, events[i:i + self.split_size]))
        return out

    def _reclaim(self):
        """窗口回收：连续确认前缀移出窗口，并推进源游标。"""
        ordered = sorted(self.window, key=lambda e: e["first_seq"])
        kept, cursor = [], self.cursor
        for e in ordered:
            if e["acked"] and e["first_seq"] == cursor + 1:
                cursor = e["last_seq"]
            else:
                kept.append(e)
        if cursor != self.cursor:
            # 游标先落盘，再压缩窗口；中间崩溃也只是重启后重复一次回收
            self.cursor_state.write({"seq": cursor})
            self.window_state.write(kept)
        elif kept != self.window:
            self.window_state.write(kept)
