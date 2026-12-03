"""两个代理的 TCP 客户端封装。"""

import socket

from .protocol import LineConn


class SourceClient:
    def __init__(self, host: str, port: int):
        self.host, self.port = host, port

    def subscribe(self, topic: str, from_seq: int) -> "Subscription":
        sock = socket.create_connection((self.host, self.port), timeout=5)
        conn = LineConn(sock)
        conn.send({"op": "subscribe", "topic": topic, "from_seq": from_seq})
        return Subscription(conn)


class Subscription:
    """重建出来的订阅流；连接断开时 read_batch 抛出 ConnectionError。"""

    def __init__(self, conn: LineConn):
        self.conn = conn

    def read_batch(self, timeout: float = 0.5) -> dict:
        return self.conn.recv(timeout)

    def close(self):
        self.conn.close()


class TargetClient:
    def __init__(self, host: str, port: int):
        self.host, self.port = host, port
        self.conn: LineConn | None = None

    def connect(self):
        sock = socket.create_connection((self.host, self.port), timeout=5)
        self.conn = LineConn(sock)

    def deliver(self, delivery_id: str, events: list[dict]) -> dict:
        """发送交付并等待回执；连接中断会抛 ConnectionError，由桥接重连。"""
        if self.conn is None:
            self.connect()
        try:
            self.conn.send({"op": "deliver", "delivery_id": delivery_id, "events": events})
            return self.conn.recv()
        except (ConnectionError, OSError, TimeoutError):
            self.close()
            raise ConnectionError("交付连接中断（可能是回执丢失）")

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None
