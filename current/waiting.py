"""等待式领取的唤醒协调。

领取资格始终由数据库事务与镜像核对决定；这里只让空等少睡切片、
让本地变化及时唤醒、让客户端断开尽早被发现。通知丢失无害，
切片超时保证每个等待者都会重新核对。
"""
import threading
import time
from contextlib import contextmanager

SLICE_MS = 40  # 单次睡眠上限，约束感知镜像进度与到点事件的滞后

_conditions = {}
_waiting = {}
_guard = threading.Lock()


def _condition(band):
    with _guard:
        return _conditions.setdefault(band, threading.Condition())


def notify(band):
    """条带可能出现可领取变化（登记、暂缓重排、线路切换）时唤醒等待者。"""
    condition = _condition(band)
    with condition:
        condition.notify_all()


@contextmanager
def waiter(band):
    """登记一个处于等待阶段的领取者，供工作台与演练观察。"""
    condition = _condition(band)
    with _guard:
        _waiting[band] = _waiting.get(band, 0) + 1
    try:
        yield condition
    finally:
        with _guard:
            _waiting[band] -= 1


def counts():
    with _guard:
        return {band: count for band, count in _waiting.items() if count}


def pause(condition, wait_ms):
    """睡眠至多 wait_ms 且至多一个切片；被唤醒即返回，由调用方重新核对。"""
    left = wait_ms / 1000
    if left <= 0:
        return
    with condition:
        condition.wait(min(left, SLICE_MS / 1000))
