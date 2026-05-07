import time

from app.ingest.ratelimiter import TokenBucketLimiter


class TestTokenBucket:
    def test_allows_within_burst(self):
        lim = TokenBucketLimiter(rate=10, burst=10)
        for _ in range(10):
            assert lim.allow("k") is True
        assert lim.allow("k") is False

    def test_refills_over_time(self):
        lim = TokenBucketLimiter(rate=1000, burst=5)
        for _ in range(5):
            assert lim.allow("k")
        assert not lim.allow("k")
        time.sleep(0.02)  # 1000 t/s × 0.02s = 20 tokens > burst → cap at burst
        assert lim.allow("k")

    def test_cost_consumed_atomically(self):
        lim = TokenBucketLimiter(rate=10, burst=10)
        assert lim.allow("k", cost=10) is True
        assert lim.allow("k", cost=1) is False

    def test_keys_isolated(self):
        lim = TokenBucketLimiter(rate=1, burst=1)
        assert lim.allow("a")
        assert lim.allow("b")
        assert not lim.allow("a")
        assert not lim.allow("b")
