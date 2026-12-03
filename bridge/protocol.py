"""线路协议：TCP 之上的行分隔 JSON 报文。

源端订阅协议（桥接 -> 源代理）:
    订阅:  {"op": "subscribe", "topic": "orders", "from_seq": 12}
    批次:  {"op": "batch", "batch_id": "b7", "topic": "orders",
            "first_seq": 11, "last_seq": 20,
            "events": [{"event_id": "e11", "seq": 11, "payload": {...}}, ...]}

目标端交付协议（桥接 -> 目标代理）:
    交付:  {"op": "deliver", "delivery_id": "b7", "events": [...]}
    回执:  {"op": "ack", "delivery_id": "b7",
            "status": "accepted" | "duplicate",
            "accepted": 10, "duplicates": 0}
"""

import json


def encode(msg: dict) -> bytes:
    return (json.dumps(msg, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


class LineConn:
    """一行一个 JSON 报文的可靠连接封装。"""

    def __init__(self, sock):
        self.sock = sock
        self._reader = sock.makefile("rb")

    def send(self, msg: dict) -> None:
        self.sock.sendall(encode(msg))

    def recv(self, timeout: float | None = None) -> dict:
        if timeout is not None:
            self.sock.settimeout(timeout)
        line = self._reader.readline()
        if not line:
            raise ConnectionError("对端关闭了连接")
        return json.loads(line.decode("utf-8"))

    def close(self) -> None:
        try:
            self._reader.close()
        finally:
            try:
                self.sock.close()
            except OSError:
                pass
