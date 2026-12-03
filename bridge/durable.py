"""持久化原语：只追加日志、原子状态文件、内存估算。"""

import json
import os
import sys


class AppendLog:
    """只追加 JSON 行日志，每次 append 都 fsync，进程重启后可完整重放。"""

    def __init__(self, path: str):
        self.path = path
        self._records: list[dict] = []
        if os.path.exists(path):
            with open(path, "rb") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        self._records.append(json.loads(line))

    @property
    def records(self) -> list[dict]:
        return self._records

    def append(self, record: dict) -> None:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        with open(self.path, "ab") as f:
            f.write(line + b"\n")
            f.flush()
            os.fsync(f.fileno())
        self._records.append(record)

    def size_bytes(self) -> int:
        return os.path.getsize(self.path) if os.path.exists(self.path) else 0


class JsonState:
    """原子替换的小状态文件（游标、窗口）：tmp 文件 + rename + 目录 fsync。"""

    def __init__(self, path: str, default):
        self.path = path
        self.value = default
        if os.path.exists(path):
            with open(path, "rb") as f:
                self.value = json.loads(f.read())

    def write(self, value) -> None:
        self.value = value
        tmp = self.path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(json.dumps(value, ensure_ascii=False).encode("utf-8"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)
        # fsync 目录，保证 rename 本身落盘
        dfd = os.open(os.path.dirname(os.path.abspath(self.path)), os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)


def deep_sizeof(obj, seen: set | None = None) -> int:
    """递归估算容器内存占用（字节），循环引用安全。"""
    if seen is None:
        seen = set()
    oid = id(obj)
    if oid in seen:
        return 0
    seen.add(oid)
    size = sys.getsizeof(obj)
    if isinstance(obj, dict):
        size += sum(deep_sizeof(k, seen) + deep_sizeof(v, seen) for k, v in obj.items())
    elif isinstance(obj, (list, tuple, set, frozenset)):
        size += sum(deep_sizeof(x, seen) for x in obj)
    return size
