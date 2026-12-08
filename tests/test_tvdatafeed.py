import datetime
import json
import os
from unittest import mock

import pandas as pd
import pytest

from tvDatafeed import Interval, TvDatafeed, __version__
from tvDatafeed.main import _clean_volume, _iter_packets


def _wrap_packet(payload) -> str:
    text = payload if isinstance(payload, str) else json.dumps(payload, separators=(",", ":"))
    return f"~m~{len(text)}~m~{text}"


def test_version_bumped():
    assert __version__ == "1.3.0"


def test_parse_five_element_no_volume_index_bars():
    """TASI sector indices (TDFI, TENI, TCGI, THEI, TMTI, TRMI, TFSI) omit volume."""
    pkt1 = {
        "m": "symbol_resolved",
        "p": [
            "cs_tdfi",
            "symbol_1",
            {"timezone": "Asia/Riyadh", "name": "TDFI", "exchange": "TADAWUL"},
        ],
    }
    pkt2 = {
        "m": "timescale_update",
        "p": [
            "cs_tdfi",
            {
                "s1": {
                    "node": "n1",
                    "s": [
                        {"i": 0, "v": [1569481200.0, 3286.3501, 3315.6299, 3286.3501, 3307.53]},
                        {"i": 1, "v": [1569740400.0, 3307.53, 3340.12, 3300.0, 3325.75]},
                    ],
                }
            },
        ],
    }
    pkt3 = {"m": "series_completed", "p": ["cs_tdfi", "s1", "streaming", "s1"]}
    raw = _wrap_packet(pkt1) + _wrap_packet(pkt2) + _wrap_packet(pkt3)

    df = TvDatafeed._TvDatafeed__create_df(raw, "TADAWUL:TDFI")
    assert df is not None
    assert len(df) == 2
    assert list(df.columns) == ["symbol", "open", "high", "low", "close", "volume"]
    assert (df["symbol"] == "TADAWUL:TDFI").all()
    assert df["close"].iloc[0] == pytest.approx(3307.53)
    assert df["close"].iloc[1] == pytest.approx(3325.75)
    assert (df["volume"] == 0.0).all()
    assert df.index.tz is None


def test_parse_mixed_five_and_six_element_bars_and_sentinels():
    """Earlier missing-volume bars must not zero out later valid volume bars."""
    pkt = {
        "m": "timescale_update",
        "p": [
            "cs_mix",
            {
                "s1": {
                    "s": [
                        {"i": 0, "v": [1700000000.0, 100.0, 105.0, 99.0, 102.0]},
                        {"i": 1, "v": [1700086400.0, 102.0, 108.0, 101.0, 107.0, 1e100]},
                        {"i": 2, "v": [1700172800.0, 107.0, 110.0, 105.0, 109.0, 543210.0]},
                    ]
                }
            },
        ],
    }
    raw = _wrap_packet(pkt)
    df = TvDatafeed._TvDatafeed__create_df(raw, "TADAWUL:TASI")
    assert df is not None
    assert list(df["volume"]) == [0.0, 0.0, 543210.0]


def test_timezone_modes():
    pkt_resolved = {
        "m": "symbol_resolved",
        "p": ["cs_tz", "symbol_1", {"timezone": "Asia/Riyadh"}],
    }
    pkt_data = {
        "m": "timescale_update",
        "p": [
            "cs_tz",
            {"s1": {"s": [{"i": 0, "v": [1796713200.0, 4371.34, 4393.5, 4360.27, 4380.04]}]}},
        ],
    }
    raw = _wrap_packet(pkt_resolved) + _wrap_packet(pkt_data)

    df_utc = TvDatafeed._TvDatafeed__create_df(raw, "TADAWUL:TDFI", timezone="UTC")
    assert str(df_utc.index.tz) == "UTC"
    assert df_utc.index[0] == pd.Timestamp("2026-12-08 07:00:00", tz="UTC")

    df_riyadh = TvDatafeed._TvDatafeed__create_df(raw, "TADAWUL:TDFI", timezone="Asia/Riyadh")
    assert str(df_riyadh.index.tz) == "Asia/Riyadh"
    assert df_riyadh.index[0] == pd.Timestamp("2026-12-08 10:00:00", tz="Asia/Riyadh")

    df_exch = TvDatafeed._TvDatafeed__create_df(raw, "TADAWUL:TDFI", timezone="exchange")
    assert df_exch.index.tz is None
    assert df_exch.index[0] == pd.Timestamp("2026-12-08 10:00:00")


def test_iter_packets_handles_arabic_and_heartbeats():
    hb = _wrap_packet("~h~7")
    qsd = _wrap_packet(
        {
            "m": "qsd",
            "p": [
                "qs_1",
                {
                    "n": "TADAWUL:TASI",
                    "v": {"local_description": "المؤشر العام للسوق السعودي 🚀"},
                },
            ],
        }
    )
    done = _wrap_packet({"m": "quote_completed", "p": ["qs_1", "TADAWUL:TASI"]})
    packets = list(_iter_packets(hb + qsd + done))
    assert packets[0] == ("hb", "~h~7")
    assert packets[1][0] == "json" and packets[1][1]["m"] == "qsd"
    assert packets[2][0] == "json" and packets[2][1]["m"] == "quote_completed"


def test_backward_compatible_init_no_selenium_or_input(tmp_path, monkeypatch):
    monkeypatch.setattr(TvDatafeed, "path", str(tmp_path / ".tv_datafeed"))
    monkeypatch.setattr("builtins.input", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("input() called")))

    tv = TvDatafeed(
        username=None,
        password=None,
        chromedriver_path="/unused/chromedriver",
        auto_login=False,
    )
    assert tv.token == "unauthorized_user_token"
    assert tv.chromedriver_path == "/unused/chromedriver"
    tv.clear_cache()


def test_persistent_ws_reuses_connection_echoes_heartbeat_and_isolates_sessions():
    created_sockets = []

    class FakePersistentWS:
        def __init__(self):
            self.sent = []
            self.closed = False
            self.connected = True
            self.sock = None
            self._inbox = []

        def send(self, message):
            self.sent.append(message)
            for kind, pkt in _iter_packets(message):
                if kind == "json" and pkt.get("m") == "create_series":
                    cs = pkt["p"][0]
                    # find latest resolve_symbol for this chart session
                    sym = "UNKNOWN"
                    for prev in reversed(self.sent):
                        for pk, pp in _iter_packets(prev):
                            if pk == "json" and pp.get("m") == "resolve_symbol" and pp["p"][0] == cs:
                                sym = json.loads(pp["p"][2][1:])["symbol"]
                                break
                        if sym != "UNKNOWN":
                            break

                    stale_other_session = _wrap_packet(
                        {
                            "m": "du",
                            "p": ["cs_staleoldsession", {"s1": {"s": [{"i": 0, "v": [1.0, 9, 9, 9, 9, 9]}]}}],
                        }
                    )
                    hb = _wrap_packet("~h~1")
                    bar_v = (
                        [1700000000.0, 10000.0, 10100.0, 9950.0, 10050.0, 80000000.0]
                        if sym.endswith("TASI")
                        else [1700000000.0, 4300.0, 4350.0, 4290.0, 4320.0]
                    )
                    ts_upd = _wrap_packet(
                        {"m": "timescale_update", "p": [cs, {"s1": {"s": [{"i": 0, "v": bar_v}]}}]}
                    )
                    comp = _wrap_packet({"m": "series_completed", "p": [cs, "s1", "streaming", "s1"]})
                    self._inbox.append(stale_other_session + hb + ts_upd + comp)

        def recv(self):
            if not self._inbox:
                raise ConnectionError("eof")
            return self._inbox.pop(0)

        def close(self):
            self.closed = True
            self.connected = False

    def factory(*args, **kwargs):
        assert "header" in kwargs
        assert kwargs["header"]["Origin"] == "https://data.tradingview.com"
        ws = FakePersistentWS()
        created_sockets.append(ws)
        return ws

    with mock.patch("tvDatafeed.main.create_connection", side_effect=factory):
        with TvDatafeed() as tv:
            df1 = tv.get_hist("TADAWUL:TASI", interval=Interval.in_daily, n_bars=1)
            df2 = tv.get_hist("TADAWUL:TDFI", interval=Interval.in_daily, n_bars=1)

    # Both symbols shared ONE persistent WebSocket connection
    assert len(created_sockets) == 1
    ws = created_sockets[0]
    assert ws.closed is True
    # Heartbeat ~h~1 was echoed
    assert "~m~4~m~~h~1" in ws.sent
    # Deprecated force_permission flag was NOT sent
    assert not any("force_permission" in s for s in ws.sent)
    # Stale cs_staleoldsession packet did NOT contaminate df1 or df2
    assert len(df1) == 1 and df1["close"].iloc[0] == 10050.0 and df1["volume"].iloc[0] == 80000000.0
    assert len(df2) == 1 and df2["close"].iloc[0] == 4320.0 and df2["volume"].iloc[0] == 0.0


def test_transient_drop_reconnects_and_succeeds_while_symbol_error_fails_fast():
    attempts = {"connects": 0}

    class FlakyWS:
        def __init__(self, fail_mode=None):
            self.fail_mode = fail_mode
            self.sent = []
            self.connected = True
            self.sock = None

        def send(self, message):
            self.sent.append(message)

        def recv(self):
            if self.fail_mode == "drop":
                raise ConnectionError("Connection to remote host was lost.")
            cs = None
            for m in reversed(self.sent):
                for kind, pkt in _iter_packets(m):
                    if kind == "json" and pkt.get("m") == "create_series":
                        cs = pkt["p"][0]
                        break
                if cs:
                    break
            if self.fail_mode == "symbol_error":
                return _wrap_packet({"m": "symbol_error", "p": [cs, "symbol_1", "invalid symbol"]})
            return _wrap_packet(
                {"m": "timescale_update", "p": [cs, {"s1": {"s": [{"i": 0, "v": [1700000000.0, 1, 2, 0.5, 1.5]}]}}]}
            ) + _wrap_packet({"m": "series_completed", "p": [cs, "s1", "streaming", "s1"]})

        def close(self):
            self.connected = False

    modes = ["drop", None, "symbol_error"]

    def factory(*args, **kwargs):
        mode = modes[attempts["connects"]]
        attempts["connects"] += 1
        return FlakyWS(fail_mode=mode)

    with mock.patch("tvDatafeed.main.create_connection", side_effect=factory):
        with mock.patch("tvDatafeed.main.time.sleep"):
            tv = TvDatafeed(max_retries=3)
            df = tv.get_hist("TADAWUL:TENI", interval="1D", n_bars=1)
            assert df is not None and len(df) == 1
            assert attempts["connects"] == 2

            # Force a new connection for symbol_error check and verify no retry
            tv.close()
            bad = tv.get_hist("TADAWUL:INVALID_XYZ", interval="1D", n_bars=1)
            assert bad is None
            assert attempts["connects"] == 3
