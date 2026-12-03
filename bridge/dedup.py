"""目标端两种去重索引：按整批交付 ID 去重 vs 按事件 ID 去重。

两者都从目标 WAL 重放构建（见 target.py），区别只在索引粒度。
"""

from .durable import deep_sizeof


class BatchDedup:
    """整批去重：索引键是 delivery_id。

    内存与批次数成正比；但幂等性与"请求形状"绑定——同一个批只要换一个
    delivery_id（例如拆批重传）就无法识别，事件会被整体重复落盘。
    """

    name = "batch"

    def __init__(self):
        self._ids: set[str] = set()

    def check(self, delivery_id: str, events: list[dict]):
        """返回 (本次实际接受的事件, 是否整单重复)。"""
        if delivery_id in self._ids:
            return [], True
        self._ids.add(delivery_id)
        return list(events), False

    def absorb_record(self, record: dict) -> None:
        """从 WAL 记录重建索引。"""
        self._ids.add(record["delivery_id"])

    @property
    def entries(self) -> int:
        return len(self._ids)

    def memory_bytes(self) -> int:
        return deep_sizeof(self._ids)


class EventDedup:
    """事件去重：索引键是每个事件的 event_id。

    内存与事件总数成正比（同样流量下约为整批索引的 批大小 倍），
    但交付请求如何拆分、重试、合并都不影响幂等性，部分重复只落盘缺失事件。
    """

    name = "event"

    def __init__(self):
        self._ids: set[str] = set()

    def check(self, delivery_id: str, events: list[dict]):
        accepted = [e for e in events if e["event_id"] not in self._ids]
        self._ids.update(e["event_id"] for e in accepted)
        # 全部事件已见过 -> 纯重复回执；否则只落盘新事件
        return accepted, len(accepted) == 0

    def absorb_record(self, record: dict) -> None:
        for e in record["events"]:
            self._ids.add(e["event_id"])

    @property
    def entries(self) -> int:
        return len(self._ids)

    def memory_bytes(self) -> int:
        return deep_sizeof(self._ids)


def build_index(mode: str):
    if mode == "batch":
        return BatchDedup()
    if mode == "event":
        return EventDedup()
    raise ValueError(f"未知去重模式: {mode}")
