"""目标消息代理：交付先 fsync 落盘（WAL），再返回回执，重启重放 WAL。

关键故障注入点 drop_ack：事件已经落盘，但回执被吞掉，模拟
"目标接收成功却丢失回执"。此时桥接只能靠持久信息决定是否重传，
重传是否产生重复完全由去重索引（dedup.py）的粒度决定。
"""

import socketserver
import threading

from .dedup import build_index
from .durable import AppendLog
from .protocol import LineConn


class TargetBroker:
    def __init__(self, workdir: str, dedup_mode: str = "event",
                 host: str = "127.0.0.1", port: int = 0):
        self.wal = AppendLog(f"{workdir}/target.wal")
        self.dedup = build_index(dedup_mode)
        self._lock = threading.Lock()
        # 故障注入：落盘后还要吞掉多少次回执（持久计数，目标重启前一直有效）
        self.acks_to_drop = 0
        # 启动时重放 WAL 重建去重索引
        for record in self.wal.records:
            self.dedup.absorb_record(record)
        self._server = _TargetServer((host, port), _make_handler(self))
        self._server.daemon_threads = True

    @property
    def address(self):
        return self._server.server_address

    def start(self):
        threading.Thread(target=self._server.serve_forever,
                         name="target-broker", daemon=True).start()

    def shutdown(self):
        self._server.shutdown()
        self._server.server_close()

    def deliver(self, delivery_id: str, events: list[dict]) -> dict | None:
        """落盘并返回回执；drop_next_ack 时返回 None 模拟回执丢失。"""
        with self._lock:
            accepted, is_dup = self.dedup.check(delivery_id, events)
            if accepted:
                # 去重判定与落盘在同一把锁内、同一条 WAL 记录，原子边界一致
                self.wal.append({
                    "op": "delivered",
                    "delivery_id": delivery_id,
                    "events": accepted,
                })
            if self.acks_to_drop > 0:
                self.acks_to_drop -= 1
                return None
            return {
                "op": "ack",
                "delivery_id": delivery_id,
                "status": "duplicate" if is_dup else "accepted",
                "accepted": len(accepted),
                "duplicates": len(events) - len(accepted),
            }

    def all_events(self) -> list[dict]:
        return [e for r in self.wal.records for e in r["events"]]


class _TargetServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True


def _make_handler(broker: TargetBroker):
    class _Handler(socketserver.StreamRequestHandler):
        def handle(self):
            conn = LineConn(self.request)
            try:
                while True:
                    msg = conn.recv()
                    if msg["op"] != "deliver":
                        break
                    ack = broker.deliver(msg["delivery_id"], msg["events"])
                    if ack is None:
                        # 模拟回执在网络上丢失：直接断开，桥接侧表现为连接错误
                        break
                    conn.send(ack)
            except (ConnectionError, OSError):
                pass
            finally:
                conn.close()

    return _Handler
