"""The Python binding: round trips in one process and across processes, inline and arena (copied and zero-copy),
backpressure, size checks, timeouts.  pytest python/tests  (after `uv pip install .` into the venv)"""

import multiprocessing as mp
import os
import subprocess
import sys
import time

import numpy as np
import pytest

import fastmq


@pytest.fixture
def topic(request):
    name = f"fmq_test_{os.getpid()}_{request.node.name}"[:60].replace("[", "_").replace("]", "_")
    fastmq.unlink(name)
    yield name
    fastmq.unlink(name)


def test_inline_round_trip_numpy_type_timestamp(topic):
    pub = fastmq.Publisher(topic, max_size=256, capacity=16)
    sub = fastmq.Subscriber(topic, max_size=256, capacity=16, connect_timeout=0)  # 0: attach now (it is there)
    assert fastmq.exists(topic) and sub.publisher_alive and (pub.max_size, pub.capacity) == (256, 16)
    q = np.array([0.1, -0.2, 0.3, 1.5, 2.0, -3.0])
    t0 = time.monotonic_ns()
    assert pub.publish(q, type=7)
    assert pub.publish(b"hello", timestamp_ns=42)
    m = sub.receive(timeout=0.1)
    assert m.type == 7 and t0 <= m.timestamp_ns <= time.monotonic_ns()  # the same clock as time.monotonic_ns
    assert np.array_equal(np.frombuffer(m.data, np.float64), q)
    m = sub.receive(timeout=0.1)
    assert m.data == b"hello" and m.timestamp_ns == 42 and m.type == 0
    assert sub.receive(timeout=0.0) is None  # empty: no wait
    t = time.perf_counter()
    assert sub.receive(timeout=0.05) is None and time.perf_counter() - t >= 0.045


def _second_publisher(topic):
    try:
        fastmq.Publisher(topic, max_size=64, capacity=4)
    except RuntimeError as e:
        raise SystemExit(3 if "already owns" in str(e) else 4)


def test_backpressure_limits_and_size_checks(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    assert all(pub.publish(bytes([k]) * 8, timeout=0) for k in range(4))
    assert not pub.publish(b"x", timeout=0)  # full: the reader has not read
    t = time.perf_counter()
    assert not pub.publish(b"x", timeout=0.02) and time.perf_counter() - t >= 0.015
    with pytest.raises(ValueError, match="max_size is 64"):
        pub.publish(b"y" * 65)
    with pytest.raises(ValueError, match="exists with .* a Subscriber of these sizes needs"):
        fastmq.Subscriber(topic, max_size=256, capacity=4)  # not the publisher's sizes: refused, not a crash
    with pytest.raises(ValueError, match="max_size must be one of"):
        fastmq.Publisher(topic + "x", max_size=100)
    with pytest.raises(ValueError, match="capacity must be one of"):
        fastmq.Publisher(topic + "x", capacity=10)
    p = mp.get_context("spawn").Process(target=_second_publisher, args=(topic,))  # one publisher per topic: another
    p.start()                                                                      # live process is refused
    p.join(10)
    assert p.exitcode == 3
    sub = fastmq.Subscriber(topic, max_size=64, capacity=4)
    assert [sub.receive(0).data[0] for _ in range(4)] == [0, 1, 2, 3]  # in order
    with pytest.raises(RuntimeError, match="timed out waiting for a publisher"):  # the strict way
        fastmq.Subscriber(topic + "_none", connect_timeout=0.05, reconnect=False)


def _echo(topic_in, topic_out, n):
    """Another process: echoes n messages back, adding 1 to each float."""
    sub = fastmq.Subscriber(topic_in, max_size=256, capacity=64)
    pub = fastmq.Publisher(topic_out, max_size=256, capacity=64)
    for _ in range(n):
        m = sub.receive(timeout=5.0)
        pub.publish(np.frombuffer(m.data, np.float64) + 1.0, type=m.type, timestamp_ns=m.timestamp_ns, timeout=1.0)


def test_cross_process_round_trip(topic):
    """A joint command loop with another process: send, it answers; all arrive in order, the round trip is short."""
    up, down = topic + "_up", topic + "_down"
    for t in (up, down):
        fastmq.unlink(t)
    pub = fastmq.Publisher(up, max_size=256, capacity=64)
    p = mp.get_context("spawn").Process(target=_echo, args=(up, down, 500))
    p.start()
    try:
        sub = fastmq.Subscriber(down, max_size=256, capacity=64, connect_timeout=10.0)
        rtt = []
        for k in range(500):
            q = np.full(7, float(k))
            pub.publish(q, type=k, timeout=1.0)
            m = sub.receive(timeout=2.0)
            assert m is not None and m.type == k and np.array_equal(np.frombuffer(m.data, np.float64), q + 1)
            rtt.append(time.monotonic_ns() - m.timestamp_ns)
        assert np.median(rtt) < 2e6, np.median(rtt)  # well under 2 ms (Hybrid: a few hundred microseconds)
    finally:
        p.join(5)
        for t in (up, down):
            fastmq.unlink(t)
    assert p.exitcode == 0


def test_arena_copy_and_zero_copy(topic):
    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=4)
    sub = fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=4)
    assert pub.arena_bytes == 4 * 1024 * 1024 and sub.publisher_alive
    img = (np.arange(480 * 640, dtype=np.uint32) % 251).astype(np.uint8).reshape(480, 640)
    assert pub.publish(img, type=1, width=640, height=480)
    f = sub.receive(timeout=0.1)
    assert (f.type, f.width, f.height) == (1, 640, 480)
    assert np.array_equal(np.frombuffer(f.data, np.uint8).reshape(480, 640), img)
    # zero-copy both ways: write into the arena, read it there
    c = pub.claim(img.nbytes)
    np.frombuffer(c.buffer, np.uint8)[:] = img.ravel()[::-1]
    c.publish(type=2, width=640, height=480)
    with pytest.raises(Exception, match="published"):
        c.publish()
    seen = {}

    def on_frame(info, view):
        seen.update(info, ok=np.array_equal(np.frombuffer(view, np.uint8), img.ravel()[::-1]))

    assert sub.receive_into(on_frame, timeout=0.1)
    assert seen["ok"] and seen["type"] == 2 and seen["size"] == img.nbytes
    assert not sub.receive_into(on_frame, timeout=0.0)
    pub.publish(b"abc")
    with pytest.raises(ZeroDivisionError):  # an error in the callback reaches the caller
        sub.receive_into(lambda info, view: 1 / 0, timeout=0.1)
    # backpressure: the ring holds `capacity` frames
    assert all(pub.publish(b"z" * 1000) for _ in range(4)) and not pub.publish(b"z" * 1000)
    assert pub.claim(10 * 1024 * 1024) is None  # more than half the arena
    with pytest.raises(ValueError, match="needs"):
        fastmq.ArenaSubscriber(topic, capacity=8, arena_mb=4)


def test_subscriber_first_then_publisher_restarts(topic):
    """Auto-reconnect: a subscriber made before its publisher attaches when it comes; when the publisher starts over
    on a fresh segment (unlink, create: another process, a restart), the subscriber follows it, and gets nothing
    stale from the old one."""
    sub = fastmq.Subscriber(topic, max_size=64, capacity=4)  # no publisher yet: no error
    assert not sub.attached and not sub.publisher_alive and sub.receive(timeout=0.02) is None
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    pub.publish(b"one")
    assert sub.receive(timeout=0.1).data == b"one" and sub.attaches == 1
    pub.publish(b"stale")
    del pub  # gone
    assert sub.attached and not sub.publisher_alive
    fastmq.unlink(topic)
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)  # a fresh segment
    pub.publish(b"two")
    assert sub.receive(timeout=0.1).data == b"two" and sub.attaches == 2
    assert sub.wait_for_publisher(0.1)
    # waiting in receive() covers the publisher's arrival too
    fastmq.unlink(topic)
    del pub
    p = mp.get_context("spawn").Process(target=_late_publisher, args=(topic,))
    p.start()
    try:
        msg = sub.receive(timeout=10.0)
        assert msg is not None and msg.data == b"late" and sub.attaches == 3
    finally:
        p.join(10)
    with pytest.raises(ValueError, match="exists with"):  # still checked at every attach
        fastmq.unlink(topic)
        other = fastmq.Publisher(topic, max_size=256, capacity=4)  # noqa: F841 (other sizes)
        sub.receive(timeout=0.1)


def _late_publisher(topic):
    time.sleep(0.3)
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    pub.publish(b"late")
    time.sleep(1.0)  # alive while it is read


# ---- regressions from the safety audit (2026-12-06) -----------------------------------------------------------------

def test_arena_never_overwrites_unread_frames(topic):
    """Three 400 KB frames in a 1 MB arena, none read: the third would wrap onto the first; it is refused instead."""
    pub = fastmq.ArenaPublisher(topic, capacity=16, arena_mb=1)
    sub = fastmq.ArenaSubscriber(topic, capacity=16, arena_mb=1, connect_timeout=0.5)
    n = 400 * 1024
    assert [pub.publish(bytes([i + 1]) * n, type=i) for i in range(3)] == [True, True, False]
    f = sub.receive(0.1)
    assert f.type == 0 and f.data == b"\x01" * n
    assert pub.publish(b"\x03" * n, type=2)  # frame 0 released: room at the start again
    assert sub.receive(0.1).data == b"\x02" * n and sub.receive(0.1).data == b"\x03" * n
    for i in range(200):  # many wraps with varying sizes, every frame intact and in order
        k = 1000 + 7919 * i % 300_000
        assert pub.publish(bytes([i % 251]) * k, type=i)
        g = sub.receive(0.1)
        assert g.type == i and len(g.data) == k and g.data[0] == g.data[-1] == i % 251


def _run(code: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)


def test_buffers_keep_their_mapping_alive(topic):
    """A claimed frame's buffer and a view kept from receive_into stay valid after the publisher / subscriber are
    gone (they used to point into unmapped memory: a segfault). Run in a child so a crash fails the test."""
    r = _run(f"""
import gc, fastmq
pub = fastmq.ArenaPublisher({topic!r}, capacity=4, arena_mb=1)
buf = pub.claim(4096).buffer
del pub; gc.collect(); fastmq.unlink({topic!r})
buf[0] = 1; assert buf[0] == 1
pub = fastmq.ArenaPublisher({topic!r}, capacity=4, arena_mb=1)
sub = fastmq.ArenaSubscriber({topic!r}, capacity=4, arena_mb=1, connect_timeout=0.5)
pub.publish(b"A" * 100)
kept = []
assert sub.receive_into(lambda info, v: kept.append(v[:]), 0.1)
del sub, pub; gc.collect(); fastmq.unlink({topic!r})
assert bytes(kept[0][:3]) == b"AAA"
print("ok")
""")
    assert r.returncode == 0 and r.stdout.strip() == "ok", r.stderr


_CRAFT = """
import mmap, os, struct, fastmq
def crc32c(b):
    crc = 0xFFFFFFFF
    for x in b:
        crc ^= x
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 & -(crc & 1))
    return crc ^ 0xFFFFFFFF
T = {topic!r}
p = fastmq.ArenaPublisher(T, capacity=4, arena_mb=1); del p   # a segment with no live writer
fd = os.open("/dev/shm/" + T.lstrip("/"), os.O_RDWR); m = mmap.mmap(fd, 4096); os.close(fd)
"""


def test_corrupt_arena_header_is_not_trusted(topic):
    """Offsets and lengths in shared memory are untrusted: a huge write cursor (publisher) or a descriptor whose
    offset + length overflows (subscriber) used to write or read outside the mapping."""
    if not crc_is_crc32c():
        pytest.skip("this build's CRC is not CRC32C (no SSE4.2)")
    pub = _run(_CRAFT.format(topic=topic) + """
struct.pack_into("<Q", m, 80, 2**64 - 524288); m.close()   # arena_write_cursor
p = fastmq.ArenaPublisher(T, capacity=4, arena_mb=1)
assert p.publish(b"x" * 524288)
print("ok")
""")
    assert pub.returncode == 0 and pub.stdout.strip() == "ok", pub.stderr
    fastmq.unlink(topic)
    sub = _run(_CRAFT.format(topic=topic) + """
desc = struct.pack("<QIIIIQ", 2**64 - 2**31, 2**31, 0, 0, 0, 0)
struct.pack_into("<Q", m, 64, 1)                            # write_idx: one frame
struct.pack_into("<QII", m, 256, 2, crc32c(desc), 0)        # its slot: committed, a valid checksum
m[256 + 16:256 + 48] = desc; m.close()
s = fastmq.ArenaSubscriber(T, capacity=4, arena_mb=1, connect_timeout=0.2)
try:
    f = s.receive(0.1)
    assert f is None, "a frame from outside the arena"
except fastmq.CorruptedError:
    pass
print("ok")
""")
    assert sub.returncode == 0 and sub.stdout.strip() == "ok", sub.stderr


def crc_is_crc32c() -> bool:
    import platform

    return platform.machine() in ("x86_64", "AMD64", "aarch64", "arm64")
