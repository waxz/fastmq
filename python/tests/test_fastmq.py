"""The Python binding: round trips in one process and across processes, inline and arena (copied and zero-copy),
backpressure, size checks, timeouts.  pytest python/tests  (after `uv pip install .` into the venv)"""

import multiprocessing as mp
import os
import struct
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


def _crc32c(b: bytes) -> int:
    crc = 0xFFFFFFFF
    for x in b:
        crc ^= x
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82F63B78 & -(crc & 1))
    return crc ^ 0xFFFFFFFF


def test_checksum_is_crc32c(topic):
    """The descriptor checksum the publisher writes (hardware CRC here) is CRC32C over the descriptor's bytes, as the
    software fallback computes it (it used CRC32's polynomial: builds with and without SSE4.2 disagreed)."""
    import mmap
    import struct

    assert _crc32c(b"123456789") == 0xE3069283
    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)
    assert pub.publish(b"q" * 1000, type=5, width=7, height=9, timestamp_ns=123456789)
    fd = os.open("/dev/shm/" + topic, os.O_RDONLY)
    m = mmap.mmap(fd, 4096, prot=mmap.PROT_READ)
    os.close(fd)
    seq, checksum = struct.unpack_from("<QI", m, 256)  # slot 0
    desc = bytes(m[256 + 16:256 + 48])
    m.close()
    assert seq == 2 and struct.unpack("<QIIIIQ", desc) == (0, 1000, 5, 7, 9, 123456789)
    assert checksum == _crc32c(desc)


def test_segments_are_private_to_their_user(topic):
    """Segments are created 0600 (they were 0666: any local user could read and forge messages)."""
    fastmq.Publisher(topic, max_size=64, capacity=4)
    assert os.stat("/dev/shm/" + topic).st_mode & 0o777 == 0o600
    fastmq.unlink(topic)
    fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)
    assert os.stat("/dev/shm/" + topic).st_mode & 0o777 == 0o600


@pytest.mark.skipif(os.geteuid() != 0, reason="needs root to give a segment to another user")
def test_another_users_segment_is_refused(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    os.chown("/dev/shm/" + topic, 65534, 65534)
    with pytest.raises(RuntimeError, match="owned by uid 65534"):
        fastmq.Subscriber(topic, max_size=64, capacity=4).receive(0.1)
    del pub


def test_one_publisher_per_topic_in_a_process(topic):
    """A second publisher on the same topic in the same process is refused (it passed: two writers on one ring)."""
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    with pytest.raises(RuntimeError, match="already has a publisher"):
        fastmq.Publisher(topic, max_size=64, capacity=4)
    assert pub.publish(b"still mine", timeout=0)
    del pub
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)  # the first one gone: taken over
    assert pub.publish(b"x", timeout=0)
    a = topic + "_a"
    fastmq.unlink(a)
    try:
        apub = fastmq.ArenaPublisher(a, capacity=4, arena_mb=1)
        with pytest.raises(RuntimeError, match="already has a publisher"):
            fastmq.ArenaPublisher(a, capacity=4, arena_mb=1)
        del apub
    finally:
        fastmq.unlink(a)


def _racing_publisher(topic, start, q):
    while time.monotonic() < start:
        pass
    try:
        pub = fastmq.Publisher(topic, max_size=64, capacity=4)
        q.put("won")
        time.sleep(1.0)  # alive while the others try
        del pub
    except RuntimeError as e:
        q.put("lost" if "already owns" in str(e) else repr(e))


def test_publishers_starting_together_one_wins(topic):
    """Ownership is a compare-and-swap: of several processes starting at the same moment exactly one publishes."""
    ctx = mp.get_context("spawn")
    q = ctx.Queue()
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)  # make the segment, then leave it ownerless
    del pub
    start = time.monotonic() + 1.5
    procs = [ctx.Process(target=_racing_publisher, args=(topic, start, q)) for _ in range(6)]
    for p in procs:
        p.start()
    results = [q.get(timeout=20) for _ in procs]
    for p in procs:
        p.join(10)
    assert sorted(results) == ["lost"] * 5 + ["won"], results


def test_claim_rules(topic):
    """One claim open at a time: a second claim() (or publish()) raises instead of overwriting the first claim's
    descriptor; a published frame cannot publish again; a dropped claim is given up."""
    pub = fastmq.ArenaPublisher(topic, capacity=8, arena_mb=1)
    sub = fastmq.ArenaSubscriber(topic, capacity=8, arena_mb=1)
    c1 = pub.claim(100)
    with pytest.raises(RuntimeError, match="still open"):
        pub.claim(200)
    with pytest.raises(RuntimeError, match="still open"):
        pub.publish(b"copy")
    c1.buffer[:] = b"1" * 100
    c1.publish(type=1)
    c2 = pub.claim(200)
    c2.buffer[:] = b"2" * 200
    with pytest.raises(RuntimeError, match="published"):
        c1.publish(type=99)  # an older claim cannot publish the open one
    c2.publish(type=2)
    f1, f2 = sub.receive(0.1), sub.receive(0.1)
    assert (f1.type, f1.data) == (1, b"1" * 100) and (f2.type, f2.data) == (2, b"2" * 200)
    assert sub.receive(0) is None
    c3 = pub.claim(300)
    del c3  # dropped unpublished: its claim is given up, nothing is sent
    assert pub.publish(b"3" * 10, type=3)
    f3 = sub.receive(0.1)
    assert (f3.type, f3.data) == (3, b"3" * 10) and sub.receive(0) is None


def test_receive_into_consumes_the_frame_when_the_callback_raises(topic):
    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)
    sub = fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=1)
    pub.publish(b"poison", type=1)
    pub.publish(b"next", type=2)
    with pytest.raises(ZeroDivisionError):
        sub.receive_into(lambda info, view: 1 / 0, 0.1)
    assert sub.receive(0.1).data == b"next"  # the poison frame is not delivered again
    pub.publish(b"again")
    with pytest.raises(RuntimeError, match="re-entrant"):  # a callback calling its own subscriber
        sub.receive_into(lambda info, view: sub.receive(0), 0.1)
    assert sub.receive(0) is None


def test_one_object_from_several_threads(topic):
    """One Publisher / Subscriber (and arena pair) used from several threads at once: every message arrives once,
    intact (the GIL is released in the native calls, which shared one buffer and a reattachable link unguarded).
    In a child process, so a crash fails the test."""
    r = _run(f"""
import threading, fastmq, numpy as np
T = {topic!r}
pub = fastmq.Publisher(T, max_size=4096, capacity=1024)
sub = fastmq.Subscriber(T, max_size=4096, capacity=1024)
N, W = 2000, 4
def send(w):
    for k in range(N):
        while not pub.publish(np.full(512, w * N + k, np.int64), type=w, timeout=0.01):
            pass
got, lock = [], threading.Lock()
def recv():
    while True:
        m = sub.receive(0.2)
        _ = sub.publisher_alive, sub.attached, sub.attaches
        if m is None:
            return
        a = np.frombuffer(m.data, np.int64)
        assert len(a) == 512 and (a == a[0]).all() and a[0] // N == m.type, "torn message"
        with lock:
            got.append(int(a[0]))
ts = [threading.Thread(target=send, args=(w,)) for w in range(W)] + [threading.Thread(target=recv) for _ in range(3)]
for t in ts: t.start()
for t in ts: t.join()
assert sorted(got) == list(range(W * N)), (len(got), len(set(got)))

apub = fastmq.ArenaPublisher(T + "_a", capacity=16, arena_mb=4)
asub = fastmq.ArenaSubscriber(T + "_a", capacity=16, arena_mb=4)
M = 1000
def asend(w):
    for k in range(M):
        v = w * M + k
        while True:
            try:  # either raises while the other thread's claim is open
                if w == 0:
                    if apub.publish(np.full(4096, v, np.int32), type=v):
                        break
                    continue
                c = apub.claim(4096 * 4)
            except RuntimeError:
                continue
            if c is not None:
                np.frombuffer(c.buffer, np.int32)[:] = v
                c.publish(type=v)
                break
agot = []
def arecv(zero_copy):
    def on(info, view):
        a = np.frombuffer(view, np.int32)
        assert (a == info["type"]).all(), "torn frame"
        with lock: agot.append(info["type"])
    while True:
        if zero_copy:
            if not asub.receive_into(on, 0.2):
                return
        else:
            f = asub.receive(0.2)
            if f is None:
                return
            a = np.frombuffer(f.data, np.int32)
            assert (a == f.type).all(), "torn frame"
            with lock: agot.append(f.type)
ts = [threading.Thread(target=asend, args=(w,)) for w in range(2)] + [threading.Thread(target=arecv, args=(z,)) for z in (0, 1, 1)]
for t in ts: t.start()
for t in ts: t.join()
assert sorted(agot) == list(range(2 * M)), (len(agot), len(set(agot)))
del apub, asub
fastmq.unlink(T + "_a")
print("ok")
""")
    fastmq.unlink(topic + "_a")
    assert r.returncode == 0 and r.stdout.strip() == "ok", r.stdout + r.stderr


def test_subscriber_waits_for_an_uninitialised_segment(topic):
    """A segment that exists but is not initialised yet (its publisher still creating it) is 'not attached yet':
    receive() returns None and keeps trying, instead of raising."""
    import mmap

    p = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)
    del p
    fd = os.open("/dev/shm/" + topic, os.O_RDWR)
    m = mmap.mmap(fd, 4096)
    os.close(fd)
    m[0:8] = bytes(8)  # magic and `initialized`: as between ftruncate and init_header
    m.close()
    sub = fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=1)
    assert sub.receive(0.3) is None and not sub.attached
    fastmq.unlink(topic)
    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)
    pub.publish(b"ready")
    assert sub.receive(1.0).data == b"ready"


def _big_arena_publisher(topic):
    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=256)
    pub.publish(b"big" * 1000, type=1)
    time.sleep(2.0)
    del pub


def test_large_arena_subscriber_attaches_during_creation(topic):
    """A 256 MB arena's creation used to zero the whole ring (~150 ms), longer than a subscriber waits for it to be
    initialised: receive() raised. The subscriber now starts with the publisher's process and simply gets the frame."""
    t = time.perf_counter()
    p = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=256)
    assert time.perf_counter() - t < 0.05  # no longer touches the arena
    del p
    fastmq.unlink(topic)
    proc = mp.get_context("spawn").Process(target=_big_arena_publisher, args=(topic,))
    proc.start()
    try:
        sub = fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=256)
        f = sub.receive(timeout=15.0)
        assert f is not None and f.data == b"big" * 1000
    finally:
        proc.join(10)
    assert proc.exitcode == 0


# ---- regressions from the efficiency pass (2026-12-06) --------------------------------------------------------------

def test_frame_info_attributes_and_items(topic):
    """receive_into's info is a FrameInfo (it was a dict made per frame): attributes, and item access as before."""
    from collections.abc import Mapping

    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)
    sub = fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=1)
    assert pub.publish(b"0123456789", type=7, width=3, height=4, timestamp_ns=42)
    seen = []
    assert sub.receive_into(lambda info, view: seen.append((info, bytes(view))), 0.1)
    info, data = seen[0]  # (kept past the call: it is a copy of the descriptor, unlike the view)
    assert data == b"0123456789"
    expected = {"type": 7, "width": 3, "height": 4, "timestamp_ns": 42, "size": 10}
    assert (info.type, info.width, info.height, info.timestamp_ns, info.size) == (7, 3, 4, 42, 10)
    assert all(info[k] == v for k, v in expected.items())
    assert dict(info) == expected and info == expected and isinstance(info, Mapping)
    assert list(info) == list(expected) and len(info) == 5 and "type" in info and "nope" not in info and 1 not in info
    assert info.get("size") == 10 and info.get("nope", -1) == -1
    with pytest.raises(KeyError):
        info["nope"]
    d = {"ok": True}
    d.update(info)  # as the older tests use it
    assert d["type"] == 7 and "FrameInfo(type=7" in repr(info)


def test_large_frames_round_trip_byte_exact(topic):
    """receive() copies a frame once, straight into its bytes (it went through a std::string): large frames of
    several sizes, back to back, arrive byte for byte."""
    pub = fastmq.ArenaPublisher(topic, capacity=4, arena_mb=16)
    sub = fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=16)
    rng = np.random.default_rng(0)
    for n in (8 * 1024 * 1024, 1, 65535, 65536, 3 * 1024 * 1024 + 7, 4 * 1024 * 1024):
        data = rng.integers(0, 256, n, dtype=np.uint8).tobytes()
        assert pub.publish(data, type=n & 0xFFFF, width=1, height=2)
        f = sub.receive(timeout=0.5)
        assert f is not None and len(f.data) == n and f.data == data and f.type == n & 0xFFFF
    assert sub.receive(timeout=0) is None


def test_inline_unused_tail_stays_zero(topic):
    """The publisher no longer clears the whole Blob per message, only what the previous one wrote past the new size:
    the bytes after `size` are still zero (the checksum covers the whole Blob, the C++ side computes it the same)."""
    import mmap
    import struct

    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    sub = fastmq.Subscriber(topic, max_size=64, capacity=4)
    msgs = [b"a" * 64, b"bbb", b"", b"c" * 63, b"d"]
    for i, m in enumerate(msgs):
        assert pub.publish(m, type=i, timestamp_ns=1000 + i)
        got = sub.receive(timeout=0.1)
        assert got.data == m and got.type == i
    fd = os.open("/dev/shm/" + topic, os.O_RDONLY)
    mm = mmap.mmap(fd, os.fstat(fd).st_size, prot=mmap.PROT_READ)
    os.close(fd)
    try:
        for i, m in enumerate(msgs[1:], start=1):  # slots 1..3 and 0 (the last message overwrote slot 0)
            off = 192 + 128 * (i % 4)  # header, write_idx and read_idx lines; slots of 128 bytes
            _, checksum = struct.unpack_from("<QI", mm, off)
            blob = bytes(mm[off + 16:off + 16 + 16 + 64])
            assert struct.unpack_from("<IIQ", blob) == (len(m), i, 1000 + i)
            assert blob[16:16 + len(m)] == m and blob[16 + len(m):] == bytes(64 - len(m))
            assert checksum == _crc32c(blob)
    finally:
        mm.close()


def _crashing_publisher(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    pub.publish(b"before")
    time.sleep(0.3)
    os.kill(os.getpid(), 9)  # no destructor: the segment keeps this pid as its writer


def test_crashed_publisher_is_followed(topic):
    """The liveness check is rate-limited (no kill() per receive): a crashed publisher (its pid left in the segment)
    is still seen, and its replacement on a fresh segment followed."""
    p = mp.get_context("spawn").Process(target=_crashing_publisher, args=(topic,))
    p.start()
    sub = fastmq.Subscriber(topic, max_size=64, capacity=4)
    msg = sub.receive(timeout=10.0)
    assert msg is not None and msg.data == b"before"
    p.join(10)
    assert p.exitcode == -9
    t = time.monotonic()
    while sub.publisher_alive and time.monotonic() - t < 1.0:
        time.sleep(0.005)
    assert not sub.publisher_alive and sub.receive(timeout=0.05) is None
    fastmq.unlink(topic)
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    assert pub.publish(b"after")
    msg = sub.receive(timeout=0.5)
    assert msg is not None and msg.data == b"after" and sub.attaches == 2


def _publish_then_wait(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    pub.publish(b"up")
    time.sleep(30)


def test_liveness_held_while_alive_sees_the_exit(topic):
    """publisher_alive verified once is then held (a pidfd on Linux): cheap to ask every loop, and the writer's death
    is still seen at once, by the very next check."""
    p = mp.get_context("spawn").Process(target=_publish_then_wait, args=(topic,))
    p.start()
    try:
        sub = fastmq.Subscriber(topic, max_size=64, capacity=4)
        assert sub.receive(timeout=10.0) is not None
        assert sub.publisher_alive
        n, t = 2000, time.perf_counter()
        assert all(sub.publisher_alive for _ in range(n))
        per_check = (time.perf_counter() - t) / n
        assert per_check < 50e-6, per_check  # the full check reads /proc each time (several us); held, well under
    finally:
        p.kill()
        p.join(10)
    assert not sub.publisher_alive


def _start_time(pid: int) -> int:
    """Field 22 (starttime) of /proc/<pid>/stat: after the last ')' (comm may contain spaces and parentheses)."""
    with open(f"/proc/{pid}/stat", "rb") as f:
        rest = f.read().rsplit(b")", 1)[1].split()
    return int(rest[22 - 3])


@pytest.mark.skipif(not os.path.exists("/proc/self/stat"), reason="needs /proc")
@pytest.mark.parametrize("kind", ["inline", "arena"])
def test_reused_pid_does_not_block_takeover(topic, kind):
    """A crashed publisher's pid can be reused by an unrelated live process: kill(pid, 0) succeeds, but the segment
    records the owner's start time with its pid, so the topic is not held forever. Crafted header: writer_pid at 8,
    writer_start_pid at 12, writer_start_time at 16."""
    import mmap

    def make_pub():
        if kind == "inline":
            return fastmq.Publisher(topic, max_size=64, capacity=4)
        return fastmq.ArenaPublisher(topic, capacity=4, arena_mb=1)

    pub = make_pub()
    assert struct.unpack_from("<iiQ", _header(topic), 8) == (os.getpid(), os.getpid(), _start_time(os.getpid()))
    del pub  # a clean exit: writer_pid 0
    sub = (fastmq.Subscriber(topic, max_size=64, capacity=4) if kind == "inline"
           else fastmq.ArenaSubscriber(topic, capacity=4, arena_mb=1))
    fd = os.open("/dev/shm/" + topic.lstrip("/"), os.O_RDWR)
    m = mmap.mmap(fd, 64)  # the header line
    os.close(fd)
    try:
        for live in {os.getppid(), 1}:  # live processes that are not the segment's owner
            try:
                real = _start_time(live)
            except OSError:
                continue
            # the pid alone (nothing recorded for it, as a writer built before the start time leaves it): owned
            struct.pack_into("<iiQ", m, 8, live, 0, 0)
            with pytest.raises(RuntimeError, match="already owns"):
                make_pub()
            # the pid with its own start time: owned
            struct.pack_into("<iiQ", m, 8, live, live, real)
            with pytest.raises(RuntimeError, match="already owns"):
                make_pub()
            assert sub.publisher_alive
            # the pid with another process's start time (the crashed owner's): dead, taken over
            struct.pack_into("<iiQ", m, 8, live, live, real + 12345)
            assert not sub.publisher_alive
            pub = make_pub()
            assert struct.unpack_from("<iiQ", m, 8) == (os.getpid(), os.getpid(), _start_time(os.getpid()))
            assert sub.publisher_alive
            assert pub.publish(b"taken over")
            msg = sub.receive(timeout=0.5)
            assert msg is not None and bytes(msg.data) == b"taken over"
            del pub
    finally:
        m.close()


def test_own_stale_record_is_taken_over(topic):
    """A dead process that had this process's pid (its start time recorded, not ours): not "already has a publisher"."""
    import mmap

    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    del pub
    fd = os.open("/dev/shm/" + topic.lstrip("/"), os.O_RDWR)
    m = mmap.mmap(fd, 64)  # the header line
    os.close(fd)
    try:
        me = os.getpid()
        struct.pack_into("<iiQ", m, 8, me, me, _start_time(me) + 1)
        pub = fastmq.Publisher(topic, max_size=64, capacity=4)
        assert struct.unpack_from("<iiQ", m, 8) == (me, me, _start_time(me))
        with pytest.raises(RuntimeError, match="already has a publisher"):
            fastmq.Publisher(topic, max_size=64, capacity=4)
        del pub
    finally:
        m.close()


def _header(topic: str) -> bytes:
    with open("/dev/shm/" + topic.lstrip("/"), "rb") as f:
        return f.read(64)


# ---- broadcast mode: many subscribers ------------------------------------------------------------------------------


def test_broadcast_every_subscriber_gets_every_message(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)
    subs = [fastmq.Subscriber(topic, max_size=64, capacity=16, connect_timeout=0) for _ in range(4)]
    assert pub.broadcast and all(s.broadcast for s in subs)
    for k in range(10):
        assert pub.publish(struct.pack("<I", k))
    for s in subs:  # each in turn, every message, in order: reading does not take a message from the others
        assert [struct.unpack("<I", s.receive(0).data)[0] for _ in range(10)] == list(range(10))
        assert s.receive(0) is None and s.dropped == 0


def test_broadcast_publisher_never_waits_and_a_slow_subscriber_skips_ahead(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)
    fast = fastmq.Subscriber(topic, max_size=64, capacity=16, connect_timeout=0)
    slow = fastmq.Subscriber(topic, max_size=64, capacity=16, connect_timeout=0)
    got = []
    t = time.perf_counter()
    for k in range(100):
        assert pub.publish(struct.pack("<I", k), timeout=1.0)  # never full: no wait, even with a timeout
        got.append(struct.unpack("<I", fast.receive(0).data)[0])
    assert time.perf_counter() - t < 0.5
    assert got == list(range(100)) and fast.dropped == 0
    # the slow one read nothing: the ring holds the newest 16, the 84 before them are counted as missed
    assert [struct.unpack("<I", slow.receive(0).data)[0] for _ in range(16)] == list(range(84, 100))
    assert slow.receive(0) is None and slow.dropped == 84


def test_broadcast_where_a_subscriber_starts(topic):
    """Joining a running topic: the next message on. Started before its publisher: everything from the start."""
    early = fastmq.Subscriber(topic, max_size=64, capacity=16)  # no publisher yet
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)
    for k in range(5):
        pub.publish(bytes([k]))
    late = fastmq.Subscriber(topic, max_size=64, capacity=16, connect_timeout=0)
    assert late.receive(0) is None  # nothing old
    pub.publish(bytes([5]))
    assert late.receive(0.1).data == bytes([5]) and late.receive(0) is None
    assert [early.receive(0.1).data[0] for _ in range(6)] == list(range(6))


def test_broadcast_publisher_restarts(topic):
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)
    subs = [fastmq.Subscriber(topic, max_size=64, capacity=16, connect_timeout=0) for _ in range(3)]
    pub.publish(b"one")
    del pub  # gone: the segment stays, the next publisher takes it over
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)
    pub.publish(b"two")
    for s in subs:
        assert [s.receive(0.1).data for _ in range(2)] == [b"one", b"two"] and s.attaches == 1
    del pub
    fastmq.unlink(topic)
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)  # a fresh segment
    pub.publish(b"three")
    pub.publish(b"four")
    for s in subs:  # each follows it from its first message
        assert [s.receive(0.2).data for _ in range(2)] == [b"three", b"four"] and s.attaches == 2


def test_mode_is_the_publishers(topic):
    """A later publisher on the segment sets the mode; a queue publisher's reader does not get broadcast leftovers."""
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)
    sub = fastmq.Subscriber(topic, max_size=64, capacity=4, connect_timeout=0)
    assert not pub.broadcast and not sub.broadcast
    assert all(pub.publish(bytes([k]), timeout=0) for k in range(4)) and not pub.publish(b"x", timeout=0)
    del pub
    pub = fastmq.Publisher(topic, max_size=64, capacity=4, broadcast=True)
    assert sub.broadcast
    for k in range(10, 20):
        assert pub.publish(bytes([k]), timeout=0)
    assert [sub.receive(0).data[0] for _ in range(4)] == [16, 17, 18, 19]  # its own cursor: from where it was, the
    assert sub.receive(0) is None                                          # newest 4 are what is left
    del pub
    pub = fastmq.Publisher(topic, max_size=64, capacity=4)  # back to a queue
    assert not sub.broadcast and sub.receive(0) is None
    assert pub.publish(b"q", timeout=0)
    assert sub.receive(0).data == b"q"


def _broadcast_reader(topic, n, ready, q):
    sub = fastmq.Subscriber(topic, max_size=256, capacity=1024, connect_timeout=5.0)
    ready.set()
    got = []
    while len(got) < n:
        m = sub.receive(timeout=5.0)
        if m is None:
            break
        got.append(struct.unpack("<Q", m.data[:8])[0])
    q.put((got == list(range(n)), len(got), sub.dropped))


def test_broadcast_across_processes(topic):
    n, readers = 5000, 3
    pub = fastmq.Publisher(topic, max_size=256, capacity=1024, broadcast=True)
    ctx = mp.get_context("spawn")
    q = ctx.Queue()
    ready = [ctx.Event() for _ in range(readers)]
    ps = [ctx.Process(target=_broadcast_reader, args=(topic, n, ready[i], q)) for i in range(readers)]
    for p in ps:
        p.start()
    assert all(e.wait(20) for e in ready)
    for k in range(n):
        pub.publish(struct.pack("<Q", k) + bytes(56))
        if k % 512 == 511:
            time.sleep(0.01)  # stay within the ring: the readers get every message
    res = [q.get(timeout=30) for _ in range(readers)]
    for p in ps:
        p.join(10)
    assert res == [(True, n, 0)] * readers


def _write_then_exit(topic, n):
    pub = fastmq.Publisher(topic, max_size=64, capacity=16, broadcast=True)
    for k in range(n):
        pub.publish(bytes([k]))
        time.sleep(0.002)


def test_a_publisher_that_wrote_and_left_is_not_a_new_segment(topic):
    """Writes through the mapping change the segment's ctime: the subscriber must not take that for a publisher that
    started over (it attached again and, in broadcast mode, read the ring a second time)."""
    sub = fastmq.Subscriber(topic, max_size=64, capacity=16)
    p = mp.get_context("spawn").Process(target=_write_then_exit, args=(topic, 40))
    p.start()
    got = []
    t = time.monotonic()
    while time.monotonic() - t < 10 and (p.is_alive() or len(got) < 40):
        m = sub.receive(timeout=0.05)
        if m is not None:
            got.append(m.data[0])
    p.join(10)
    for _ in range(10):  # past the 20 ms liveness check: the publisher is seen gone, the segment looked up again
        assert sub.receive(timeout=0.03) is None
    assert got == list(range(40)) and sub.attaches == 1 and not sub.publisher_alive
