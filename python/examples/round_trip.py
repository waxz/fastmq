"""Round trip between two Python processes: send 7 joint values, the other process echoes them back; report the
round-trip time (median, 99th percentile) for a wait policy.

    python python/examples/round_trip.py --policy Hybrid --n 5000
"""

import argparse
import multiprocessing as mp
import time

import numpy as np

import fastmq


def echo(policy: str, n: int) -> None:
    pol = getattr(fastmq.WaitPolicy, policy)
    sub = fastmq.Subscriber("rt_up", max_size=256, capacity=64, policy=pol, connect_timeout=10)
    pub = fastmq.Publisher("rt_down", max_size=256, capacity=64, policy=pol)
    for _ in range(n):
        m = sub.receive(timeout=5)
        pub.publish(m.data, timestamp_ns=m.timestamp_ns, timeout=1)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--policy", default="Hybrid", choices=["Hybrid", "BusySpin"])
    ap.add_argument("--n", type=int, default=5000)
    a = ap.parse_args()
    for t in ("rt_up", "rt_down"):
        fastmq.unlink(t)
    pol = getattr(fastmq.WaitPolicy, a.policy)
    pub = fastmq.Publisher("rt_up", max_size=256, capacity=64, policy=pol)
    p = mp.get_context("spawn").Process(target=echo, args=(a.policy, a.n))
    p.start()
    sub = fastmq.Subscriber("rt_down", max_size=256, capacity=64, policy=pol, connect_timeout=10)
    q = np.zeros(7)
    rtt = []
    for k in range(a.n):
        q[0] = k
        pub.publish(q, timeout=1)
        m = sub.receive(timeout=5)
        rtt.append(time.monotonic_ns() - m.timestamp_ns)
    p.join()
    for t in ("rt_up", "rt_down"):
        fastmq.unlink(t)
    r = np.asarray(rtt[100:]) / 1e3
    print(f"{a.policy}: round trip median {np.median(r):.1f} us, p99 {np.percentile(r, 99):.1f} us ({a.n} messages)")


if __name__ == "__main__":
    main()
