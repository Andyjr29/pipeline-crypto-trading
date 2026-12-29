from storage.parquet_store import find_gaps, klines_to_frame, read_symbol, upsert

HOUR = 3_600_000


def kline(open_ms: int, close: str = "1.5") -> list:
    return [open_ms, "1", "2", "0.5", close, "10", open_ms + HOUR - 1, "15", 3, "0", "0", "0"]


def test_open_candle_is_dropped():
    frame = klines_to_frame("BTCUSDT", [kline(0), kline(HOUR)], now_ms=HOUR + 1)
    assert frame.height == 1


def test_upsert_is_idempotent_and_updates(tmp_path):
    rows = [kline(23 * HOUR), kline(24 * HOUR)]  # à cheval sur deux dates
    for _ in range(2):
        upsert(klines_to_frame("BTCUSDT", rows, 10**12), tmp_path, "1h")
    upsert(klines_to_frame("BTCUSDT", [kline(24 * HOUR, "9")], 10**12), tmp_path, "1h")

    stored = read_symbol(tmp_path, "1h", "BTCUSDT")
    assert stored["close"].to_list() == [1.5, 9.0]
    assert len(list(tmp_path.rglob("*.parquet"))) == 2


def test_find_gaps():
    assert find_gaps([0, HOUR, 4 * HOUR], 0, 5 * HOUR, HOUR) == [
        (2 * HOUR, 3 * HOUR),
        (5 * HOUR, 5 * HOUR),
    ]
