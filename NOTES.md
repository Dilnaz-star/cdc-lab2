# Notes

Team: Dilnaz Bekturova, Akhsen Sena Oztyurk

## How to run our image

From the root of the fork after the main-branch publish job succeeds:

```bash
export IMAGE="ghcr.io/dilnaz-star/cdc-lab2:$(git rev-parse HEAD)"
docker pull --platform linux/amd64 "$IMAGE"
DOCKER_DEFAULT_PLATFORM=linux/amd64 docker compose up -d
curl http://localhost:8001/health
docker compose down
```

## One design decision and why

We use one FIFO channel per peer, with a packet sequence number and a
background worker. Each worker retries its oldest unacknowledged packet.
This means that a broken link does not block requests or communication
with healthy peers. A duplicate packet is acknowledged without running its
operation again. A snapshot marker travels through the same queue as
transfers, so it cannot overtake them.

## One bug and its fix

Before Part 3, preserving FIFO order on each individual link was not enough
to preserve causal order between links. With A–C disconnected, C displayed
B's answer although A's question had not arrived. The causal-order test
exposed this issue. We attached pre-send message counts (seen) and delayed
delivery until all dependencies were satisfied. This also delays the
receiving-side clock update. The fix is in
[the Part 3 commit](https://github.com/Dilnaz-star/cdc-lab2/commit/0f22e7ea8539e1fdc0f817af6950e7582439ad33).

The store uses a separate vector clock per key to keep concurrent versions
until a client supplies a context that covers all of them. To reproduce the
chaos test using a fixed seed, run `SEED=42 ./test.sh -k part5`.
