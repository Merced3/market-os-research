from __future__ import annotations

from copy import deepcopy
import os
from pathlib import Path
import sys
from typing import Any, Mapping, Optional
import unittest


os.environ["MARKET_OS_DISABLE_FILE_LOGGING"] = "1"

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_providers import (  # noqa: E402
    MASSIVE_POLYGON_PROVIDER_ID,
    PolygonHistoryClient,
    extract_polygon_trade_ticks,
)
from data_stream import (  # noqa: E402
    DataStreamError,
    PROVIDER_EVIDENCE_KEY,
    STANDARD_TICK_KEYS,
)


class PolygonHistoryClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_fetches_exact_target_across_cursor_pages(self) -> None:
        end_timestamp_ms = 1_900_000_000_000
        session_factory = _MockSessionFactory(
            pages={
                None: _MockResponse(
                    status=200,
                    payload={
                        "results": _trade_results(
                            end_timestamp_ms=end_timestamp_ms,
                            start_offset=0,
                            count=3,
                        ),
                        "next_url": (
                            "https://api.polygon.io/v3/trades/QQQ"
                            "?cursor=second-page"
                        ),
                    },
                ),
                "second-page": _MockResponse(
                    status=200,
                    payload={
                        "results": _trade_results(
                            end_timestamp_ms=end_timestamp_ms,
                            start_offset=3,
                            count=3,
                        ),
                    },
                ),
            }
        )
        client = PolygonHistoryClient(
            api_key="test-api-key",
            session_factory=session_factory,
        )

        ticks = [
            tick
            async for tick in client.fetch_historical_ticks(
                symbol="qqq",
                target_count=5,
                end_timestamp_ms=end_timestamp_ms,
            )
        ]

        self.assertEqual(len(ticks), 5)
        expected_compatibility = [
            {
                "p": 350.0 + offset,
                "s": 100 + offset,
                "t": end_timestamp_ms - offset,
            }
            for offset in range(5)
        ]
        self.assertEqual(
            [
                {key: tick[key] for key in STANDARD_TICK_KEYS}
                for tick in ticks
            ],
            expected_compatibility,
        )
        self.assertTrue(
            all(
                set(tick) == STANDARD_TICK_KEYS | {PROVIDER_EVIDENCE_KEY}
                for tick in ticks
            )
        )
        self.assertTrue(
            all(isinstance(tick["p"], float) for tick in ticks)
        )
        self.assertTrue(all(isinstance(tick["s"], int) for tick in ticks))
        self.assertTrue(all(isinstance(tick["t"], int) for tick in ticks))
        for offset, tick in enumerate(ticks):
            self.assertEqual(
                tick[PROVIDER_EVIDENCE_KEY],
                {
                    "provider": MASSIVE_POLYGON_PROVIDER_ID,
                    "source": "historical",
                    "record": {
                        "price": 350.0 + offset,
                        "size": 100 + offset,
                        "sip_timestamp": (
                            end_timestamp_ms - offset
                        ) * 1_000_000,
                        "sequence_number": 10_000 - offset,
                    },
                },
            )

        self.assertEqual(len(session_factory.requests), 2)
        first_request = session_factory.requests[0]
        self.assertEqual(
            first_request["params"],
            {
                "apiKey": "test-api-key",
                "timestamp.lte": end_timestamp_ms * 1_000_000,
                "order": "desc",
                "sort": "timestamp",
                "limit": 5,
            },
        )
        self.assertEqual(
            session_factory.requests[1]["params"],
            {
                "apiKey": "test-api-key",
                "cursor": "second-page",
            },
        )

    async def test_preserves_complete_historical_trade_record_exactly(
        self,
    ) -> None:
        sip_timestamp_ns = 1_900_000_000_123_456_789
        trade = {
            "conditions": [12, 37],
            "correction": 2,
            "decimal_size": "125.5000",
            "exchange": 4,
            "id": "historical-trade-id",
            "participant_timestamp": 1_900_000_000_123_111_222,
            "price": 501.125,
            "sequence_number": 42_001,
            "sip_timestamp": sip_timestamp_ns,
            "size": 125,
            "tape": 3,
            "trf_id": 202,
            "trf_timestamp": 1_900_000_000_123_333_444,
            "future_provider_field": {"nested": ["kept", 7]},
        }
        expected_record = deepcopy(trade)
        session_factory = _MockSessionFactory(
            pages={
                None: _MockResponse(
                    status=200,
                    payload={"results": [trade]},
                )
            }
        )
        client = PolygonHistoryClient(
            api_key="test-api-key",
            session_factory=session_factory,
        )

        ticks = [
            tick
            async for tick in client.fetch_historical_ticks(
                symbol="QQQ",
                target_count=1,
                end_timestamp_ms=1_900_000_000_999,
            )
        ]
        tick = ticks[0]
        evidence = tick[PROVIDER_EVIDENCE_KEY]

        self.assertEqual(
            {key: tick[key] for key in STANDARD_TICK_KEYS},
            {"p": 501.125, "s": 125, "t": sip_timestamp_ns // 1_000_000},
        )
        self.assertEqual(evidence["provider"], MASSIVE_POLYGON_PROVIDER_ID)
        self.assertEqual(evidence["source"], "historical")
        self.assertEqual(evidence["record"], expected_record)
        self.assertEqual(evidence["record"]["sip_timestamp"], sip_timestamp_ns)

        trade["conditions"].append(999)
        trade["future_provider_field"]["nested"].append("mutated")
        self.assertEqual(evidence["record"], expected_record)

    async def test_missing_historical_optional_fields_remain_absent(self) -> None:
        trade = {
            "price": 499.75,
            "size": 10,
            "sip_timestamp": 1_900_000_000_111_222_333,
        }
        session_factory = _MockSessionFactory(
            pages={
                None: _MockResponse(
                    status=200,
                    payload={"results": [trade]},
                )
            }
        )
        client = PolygonHistoryClient(
            api_key="test-api-key",
            session_factory=session_factory,
        )

        ticks = [
            tick
            async for tick in client.fetch_historical_ticks(
                symbol="QQQ",
                target_count=1,
                end_timestamp_ms=1_900_000_000_999,
            )
        ]
        tick = ticks[0]
        record = tick[PROVIDER_EVIDENCE_KEY]["record"]

        self.assertEqual(record, trade)
        for missing_key in (
            "sequence_number",
            "conditions",
            "correction",
            "decimal_size",
            "exchange",
            "id",
            "participant_timestamp",
            "tape",
            "trf_id",
            "trf_timestamp",
        ):
            self.assertNotIn(missing_key, record)

    async def test_forbidden_subscription_raises_clear_error(self) -> None:
        session_factory = _MockSessionFactory(
            pages={
                None: _MockResponse(
                    status=403,
                    payload={"error": "not authorized"},
                    response_text="Forbidden",
                )
            }
        )
        client = PolygonHistoryClient(
            api_key="unsupported-tier-key",
            session_factory=session_factory,
        )

        with self.assertRaisesRegex(
            DataStreamError,
            "subscription tier does not support historical tick data",
        ):
            _ = [
                tick
                async for tick in client.fetch_historical_ticks(
                    symbol="QQQ",
                    target_count=2,
                    end_timestamp_ms=1_900_000_000_000,
                )
            ]


class PolygonLiveEvidenceTests(unittest.TestCase):
    def test_preserves_complete_live_trade_record_exactly(self) -> None:
        sip_timestamp_ms = 1_900_000_000_123
        trade = {
            "ev": "T",
            "sym": "QQQ",
            "x": 4,
            "i": "live-trade-id",
            "z": 3,
            "p": 501.25,
            "s": 25,
            "ds": "25.7500",
            "c": [12, 37],
            "t": sip_timestamp_ms,
            "pt": 1_900_000_000_120,
            "q": 77_001,
            "trfi": 202,
            "trft": 1_900_000_000_121,
            "future_provider_field": {"nested": ["kept", 8]},
        }
        expected_record = deepcopy(trade)

        ticks = extract_polygon_trade_ticks(
            [trade, {"ev": "status", "message": "connected"}]
        )
        tick = ticks[0]
        evidence = tick[PROVIDER_EVIDENCE_KEY]

        self.assertEqual(len(ticks), 1)
        self.assertEqual(
            {key: tick[key] for key in STANDARD_TICK_KEYS},
            {"p": 501.25, "s": 25, "t": sip_timestamp_ms},
        )
        self.assertEqual(evidence["provider"], MASSIVE_POLYGON_PROVIDER_ID)
        self.assertEqual(evidence["source"], "live")
        self.assertEqual(evidence["record"], expected_record)
        self.assertEqual(evidence["record"]["t"], sip_timestamp_ms)
        self.assertNotIn("sip_timestamp", evidence["record"])

        trade["c"].append(999)
        trade["future_provider_field"]["nested"].append("mutated")
        self.assertEqual(evidence["record"], expected_record)

    def test_missing_live_optional_fields_remain_absent(self) -> None:
        trade = {"ev": "T", "p": 501.5, "s": 10, "t": 1_900_000_000_456}

        tick = extract_polygon_trade_ticks(trade)[0]
        record = tick[PROVIDER_EVIDENCE_KEY]["record"]

        self.assertEqual(record, trade)
        for missing_key in (
            "q",
            "i",
            "c",
            "ds",
            "x",
            "z",
            "pt",
            "trfi",
            "trft",
        ):
            self.assertNotIn(missing_key, record)


class _MockResponse:
    def __init__(
        self,
        status: int,
        payload: Mapping[str, Any],
        response_text: str = "",
    ) -> None:
        self.status = status
        self._payload = dict(payload)
        self._response_text = response_text

    async def __aenter__(self) -> "_MockResponse":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    async def json(self, content_type: Optional[str] = None) -> Mapping[str, Any]:
        del content_type
        return self._payload

    async def text(self) -> str:
        return self._response_text


class _MockSession:
    def __init__(
        self,
        pages: Mapping[Optional[str], _MockResponse],
        requests: list[dict[str, Any]],
    ) -> None:
        self._pages = pages
        self._requests = requests

    async def __aenter__(self) -> "_MockSession":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    def get(
        self,
        url: str,
        params: Mapping[str, Any],
    ) -> _MockResponse:
        request_params = dict(params)
        self._requests.append({"url": url, "params": request_params})
        cursor = request_params.get("cursor")
        if cursor not in self._pages:
            return _MockResponse(
                status=400,
                payload={"error": "unexpected cursor"},
                response_text=f"unexpected cursor: {cursor}",
            )
        return self._pages[cursor]


class _MockSessionFactory:
    def __init__(
        self,
        pages: Mapping[Optional[str], _MockResponse],
    ) -> None:
        self._pages = pages
        self.requests: list[dict[str, Any]] = []

    def __call__(self) -> _MockSession:
        return _MockSession(self._pages, self.requests)


def _trade_results(
    end_timestamp_ms: int,
    start_offset: int,
    count: int,
) -> list[dict[str, Any]]:
    return [
        {
            "price": 350.0 + offset,
            "size": 100 + offset,
            "sip_timestamp": (end_timestamp_ms - offset) * 1_000_000,
            "sequence_number": 10_000 - offset,
        }
        for offset in range(start_offset, start_offset + count)
    ]


if __name__ == "__main__":
    unittest.main()
