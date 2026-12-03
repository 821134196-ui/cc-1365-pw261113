"""源消息代理：按主题的持久化只追加批次日志 + 基于游标的订阅协议。

生产者把事件组成批次提交（publish_batch），代理给批次内事件分配连续
单调的 seq，整体写入 source.log 并 fsync。桥接断开后用 from_seq 重建
订阅，从日志重放所有尚未越过游标批次。
"""

import socketserver
import threading

from .durable import AppendLog
from .protocol import LineConn


class SourceBroker:
    def __init__(self, workdir: str, host: str = "127.0.0.1", port: int = 0):
        self.log = AppendLog(f"{workdir}/source.log")
        self._lock = threading.Lock()
        self._next_seq = (
            max(e["seq"] for r in self.log.records for e in r["events"]) + 1
            if self.log.records else 1
        )
        self._server = _SourceServer((host, port), _make_handler(self))
        self._server.daemon_threads = True

    @property
    def address(self):
        return self._server.server_address

    def start(self):
        threading.Thread(target=self._server.serve_forever,
                         name="source-broker", daemon=True).start()

    def shutdown(self):
        self._server.shutdown()
        self._server.server_close()

    def publish_batch(self, batch_id: str, topic: str, payloads: list[dict]) -> dict:
        """生产者入口：批次提交，返回带 seq 的完整批次记录。"""
        with self._lock:
            events = []
            for p in payloads:
                events.append({"event_id": p["event_id"], "seq": self._next_seq, "payload": p})
                self._next_seq += 1
            record = {
                "op": "batch",
                "batch_id": batch_id,
                "topic": topic,
                "first_seq": events[0]["seq"],
                "last_seq": events[-1]["seq"],
                "events": events,
            }
            self.log.append(record)
            return record

    def replay(self, from_seq: int, topic: str) -> list[dict]:
        return [
            r for r in self.log.records
            if r["topic"] == topic and r["last_seq"] >= from_seq
        ]


class _SourceServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True


def _make_handler(broker: SourceBroker):
    class _Handler(socketserver.StreamRequestHandler):
        def handle(self):
            conn = LineConn(self.request)
            try:
                sub = conn.recv()
                assert sub["op"] == "subscribe"
                # 先重放历史，再持续接收新批次（本练习中历史重放后即关闭）
                for record in broker.replay(sub["from_seq"], sub["topic"]):
                    conn.send(record)
            except (ConnectionError, OSError):
                pass
            finally:
                conn.close()

    return _Handler
