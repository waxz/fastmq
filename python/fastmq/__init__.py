"""fastmq for Python: lock-free POSIX shared-memory queues between processes (a pybind11 binding of the C++ headers).

Small messages (control, joint states, IMU), copied through an InlineRing:

    import fastmq, numpy as np
    pub = fastmq.Publisher("joint_cmd", max_size=256, capacity=64)      # creates the topic
    pub.publish(np.array([0.1, 0.2, 0.3]))                              # any C-contiguous buffer, or bytes
    sub = fastmq.Subscriber("joint_cmd", max_size=256, capacity=64)     # in another process: the same sizes
    msg = sub.receive(timeout=0.1)                                      # a Message, or None
    q = np.frombuffer(msg.data, np.float64)

Large frames (images, point clouds) through an ArenaRing, copied or zero-copy:

    pub = fastmq.ArenaPublisher("camera", capacity=16, arena_mb=64)
    f = pub.claim(img.nbytes)                                           # zero-copy: write into shared memory
    np.frombuffer(f.buffer, np.uint8)[:] = img.ravel(); f.publish(type=1, width=640, height=480)
    sub = fastmq.ArenaSubscriber("camera", capacity=16, arena_mb=64)
    frame = sub.receive(timeout=0.1)                                    # a copy (Frame), or
    sub.receive_into(lambda info, view: process(np.frombuffer(view, np.uint8)))  # zero-copy, view valid in the call
                                                                        # info: FrameInfo (info.type or info["type"])

A topic has one publisher and one subscriber (single producer, single consumer); a second publisher, in another
process or this one, raises RuntimeError. Segments are private to their user. Each object may be used from several
threads (its calls are serialised). Both ends must use the same sizes;
a mismatch raises ValueError instead of crashing. Timestamps are CLOCK_MONOTONIC nanoseconds (time.monotonic_ns()).
A C++ node talks to a Python one with fastmq::Blob<max_size> as its message type (include/fastmq/fastmq_blob.hpp):
InlinePublisher<fastmq::Blob<256>, 64> is Publisher(max_size=256, capacity=64).
"""

from collections.abc import Mapping as _Mapping

from ._fastmq import (ARENA_CAPACITIES, ARENA_MBS, INLINE_CAPACITIES, INLINE_MAX_SIZES, VERSION, ArenaPublisher,
                      ArenaSubscriber, ClaimedFrame, CorruptedError, Frame, FrameInfo, Message, Publisher, Subscriber,
                      WaitPolicy, exists, monotonic_ns, unlink)

_Mapping.register(FrameInfo)  # receive_into's info: info.type and info["type"] (it used to be a dict)

__version__ = ".".join(map(str, VERSION))
__all__ = ["Publisher", "Subscriber", "ArenaPublisher", "ArenaSubscriber", "Message", "Frame", "FrameInfo", "ClaimedFrame",
           "WaitPolicy", "CorruptedError", "unlink", "exists", "monotonic_ns", "INLINE_MAX_SIZES", "INLINE_CAPACITIES",
           "ARENA_CAPACITIES", "ARENA_MBS"]
