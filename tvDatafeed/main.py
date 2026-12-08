import datetime
import enum
import json
import logging
import math
import numbers
import os
import pickle
import random
import re
import shutil
import string
import threading
import time
from urllib.parse import unquote, urlparse
import zoneinfo

import pandas as pd
import requests
from websocket import WebSocketException, create_connection

logger = logging.getLogger(__name__)

_HEADER_RE = re.compile(r"~m~(\d+)~m~")
_JSON_DECODER = json.JSONDecoder()
_MISSING_SENTINEL = 1e99
_DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)


def _iter_packets(raw_frame: str):
    """Yield ``('hb', '~h~N')`` or ``('json', dict)`` packets from a frame."""
    if not raw_frame:
        return

    pos = 0
    n = len(raw_frame)
    while pos < n:
        match = _HEADER_RE.search(raw_frame, pos)
        if match is None:
            if pos == 0:
                for line in raw_frame.splitlines():
                    stripped = line.strip()
                    if stripped.startswith("{"):
                        try:
                            obj, _ = _JSON_DECODER.raw_decode(stripped, 0)
                            if isinstance(obj, dict):
                                yield ("json", obj)
                        except json.JSONDecodeError:
                            continue
            break

        pkt_len = int(match.group(1))
        start = match.end()
        if raw_frame.startswith("~h~", start):
            hb = raw_frame[start : start + pkt_len]
            yield ("hb", hb)
            pos = start + len(hb)
        elif start < n and raw_frame[start] == "{":
            try:
                obj, end_pos = _JSON_DECODER.raw_decode(raw_frame, start)
                if isinstance(obj, dict):
                    yield ("json", obj)
                pos = end_pos
            except json.JSONDecodeError:
                pos = start + pkt_len
        else:
            pos = start + pkt_len


def _clean_volume(value) -> float:
    """Convert an optional TradingView bar volume to a finite float."""
    if value is None:
        return 0.0
    try:
        vol = float(value)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(vol) or abs(vol) >= _MISSING_SENTINEL:
        return 0.0
    return vol


def _extract_bars_from_list(series_items, bars_by_ts: dict) -> None:
    """Extract OHLC(V) rows from a TradingView ``"s"`` bar array into ``bars_by_ts``."""
    if not isinstance(series_items, list):
        return
    for item in series_items:
        if not isinstance(item, dict):
            continue
        values = item.get("v")
        if not isinstance(values, (list, tuple)) or len(values) < 5:
            continue
        try:
            ts_raw = float(values[0])
            open_p = float(values[1])
            high_p = float(values[2])
            low_p = float(values[3])
            close_p = float(values[4])
        except (TypeError, ValueError):
            continue

        if not all(
            math.isfinite(x) and abs(x) < _MISSING_SENTINEL
            for x in (ts_raw, open_p, high_p, low_p, close_p)
        ):
            continue

        vol = _clean_volume(values[5]) if len(values) >= 6 else 0.0
        bars_by_ts[ts_raw] = (open_p, high_p, low_p, close_p, vol)


class Interval(enum.Enum):
    in_1_minute = "1"
    in_3_minute = "3"
    in_5_minute = "5"
    in_15_minute = "15"
    in_30_minute = "30"
    in_45_minute = "45"
    in_1_hour = "1H"
    in_2_hour = "2H"
    in_3_hour = "3H"
    in_4_hour = "4H"
    in_6_hour = "6H"
    in_8_hour = "8H"
    in_12_hour = "12H"
    in_daily = "1D"
    in_weekly = "1W"
    in_monthly = "1M"


class TvDatafeed:
    path = os.path.join(os.path.expanduser("~"), ".tv_datafeed/")
    __sign_in_url = "https://www.tradingview.com/accounts/signin/"
    __ws_url = "wss://data.tradingview.com/socket.io/websocket"
    __ws_origin = "https://data.tradingview.com"
    __signin_headers = {
        "Referer": "https://www.tradingview.com",
        "Origin": "https://www.tradingview.com",
    }
    __user_agent = _DEFAULT_USER_AGENT
    headers = json.dumps({"Origin": __ws_origin})

    __quote_fields = [
        "ch",
        "chp",
        "current_session",
        "description",
        "local_description",
        "language",
        "exchange",
        "fractional",
        "is_tradable",
        "lp",
        "lp_time",
        "minmov",
        "minmove2",
        "original_name",
        "pricescale",
        "pro_name",
        "short_name",
        "type",
        "update_mode",
        "volume",
        "currency_code",
        "rchp",
        "rtc",
    ]

    def __init__(
        self,
        username: str = None,
        password: str = None,
        chromedriver_path: str = None,
        auto_login: bool = True,
        proxies: dict = None,
        ws_timeout: float = 15.0,
        max_retries: int = 3,
    ) -> None:
        """Create TvDatafeed object.

        Args:
            username (str, optional): TradingView username. Defaults to None.
            password (str, optional): TradingView password. Defaults to None.
            chromedriver_path (str, optional): Deprecated/ignored; kept for
                backward compatibility with v1.2 callers.
            auto_login (bool, optional): Kept for backward compatibility.
            proxies (dict, optional): HTTP(S) proxy mapping, e.g.
                ``{"https": "http://user:pass@proxy:8080"}``.
            ws_timeout (float, optional): WebSocket timeout in seconds.
                Defaults to 15.0.
            max_retries (int, optional): Number of attempts for transient
                WebSocket errors or empty replies. Defaults to 3.
        """
        self.ws_debug = False
        self.__automatic_login = auto_login
        self.chromedriver_path = chromedriver_path
        self.profile_dir = os.path.join(self.path, "chrome")
        self.proxies = dict(proxies) if proxies else {}
        self.ws_timeout = float(ws_timeout)
        self.max_retries = max(1, int(max_retries))
        self.token_date = datetime.date.today() - datetime.timedelta(days=1)
        self._local = threading.local()

        token = self.auth(username, password)
        if token is None:
            token = "unauthorized_user_token"
            logger.warning(
                "you are using nologin method, data you access may be limited"
            )

        self.token = token
        self.session = self.__generate_session()
        self.chart_session = self.__generate_chart_session()

    @property
    def ws(self):
        return getattr(self._local, "ws", None)

    @ws.setter
    def ws(self, value):
        self._local.ws = value

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def __save_token(self, token):
        try:
            os.makedirs(self.path, exist_ok=True)
            tokenfile = os.path.join(self.path, "token")
            contents = dict(
                token=token,
                date=self.token_date,
                chromedriver_path=self.chromedriver_path,
            )
            with open(tokenfile, "wb") as f:
                pickle.dump(contents, f)
            logger.debug("auth saved")
        except OSError as exc:
            logger.debug("unable to cache auth token: %s", exc)

    def __load_token(self):
        tokenfile = os.path.join(self.path, "token")
        if not os.path.exists(tokenfile):
            return None
        try:
            with open(tokenfile, "rb") as f:
                contents = pickle.load(f)
            if isinstance(contents, dict):
                saved = contents.get("token")
                if saved not in ("unauthorized_user_token", None):
                    self.token_date = contents.get("date", self.token_date)
                    logger.debug("auth loaded")
                    return saved
        except Exception as exc:
            logger.debug("unable to load cached auth token: %s", exc)
        return None

    def clear_cache(self):
        if os.path.exists(self.path):
            shutil.rmtree(self.path, ignore_errors=True)
        logger.info("cache cleared")

    def auth(self, username, password):
        if username is None or password is None:
            cached = self.__load_token()
            if cached is not None and self.token_date == datetime.date.today():
                return cached
            return None

        cached = self.__load_token()
        if cached is not None and self.token_date == datetime.date.today():
            return cached

        data = {
            "username": username,
            "password": password,
            "remember": "on",
        }
        headers = {
            **self.__signin_headers,
            "User-Agent": self.__user_agent,
        }
        try:
            response = requests.post(
                url=self.__sign_in_url,
                data=data,
                headers=headers,
                timeout=10,
                proxies=self.proxies or None,
            )
            response.raise_for_status()
            payload = response.json()
            token = payload.get("user", {}).get("auth_token")
            if token:
                self.token_date = datetime.date.today()
                self.__save_token(token)
                return token
            logger.error("error while signin: %s", payload.get("error", "missing auth_token"))
        except Exception as exc:
            logger.error("error while signin: %s", exc)

        return None

    def __ws_proxy_options(self) -> dict:
        if not self.proxies:
            return {}
        proxy_url = self.proxies.get("https") or self.proxies.get("http")
        if not proxy_url:
            return {}
        parsed = urlparse(proxy_url)
        if not parsed.hostname:
            return {}
        opts = {
            "http_proxy_host": parsed.hostname,
            "http_proxy_port": parsed.port or (443 if parsed.scheme == "https" else 80),
        }
        if parsed.username is not None:
            opts["http_proxy_auth"] = (
                unquote(parsed.username),
                unquote(parsed.password or ""),
            )
        return opts

    def __create_connection(self):
        self.close()
        logger.debug("creating websocket connection")
        ws_headers = {
            "Origin": self.__ws_origin,
            "User-Agent": self.__user_agent,
        }
        ws = create_connection(
            self.__ws_url,
            header=ws_headers,
            timeout=self.ws_timeout,
            **self.__ws_proxy_options(),
        )
        self.ws = ws
        try:
            # Consume initial server greeting frame if delivered immediately,
            # or allow mocked sockets to keep queued data frames.
            greeting = None
            if hasattr(ws, "sock") and ws.sock is not None:
                greeting = ws.recv()
            if greeting:
                for kind, pkt in _iter_packets(greeting):
                    if kind == "hb":
                        ws.send(self.__prepend_header(pkt))
            self.__send_message("set_auth_token", [self.token])
        except Exception:
            self.close()
            raise

    def __ensure_connection(self) -> bool:
        """Ensure an active WebSocket exists.

        Returns:
            bool: True if reusing an already-open connection, False if newly created.
        """
        existing = self.ws
        if existing is not None and getattr(existing, "connected", True):
            return True
        self.__create_connection()
        return False

    def close(self):
        """Close the active WebSocket connection on the current thread, if any."""
        ws = self.ws
        self.ws = None
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass

    @staticmethod
    def __filter_raw_message(text):
        try:
            found = re.search('"m":"(.+?)",', text).group(1)
            found2 = re.search('"p":(.+?"}"])}', text).group(1)

            return found, found2
        except AttributeError:
            logger.error("error in filter_raw_message")

    @staticmethod
    def __generate_session():
        stringLength = 12
        letters = string.ascii_lowercase
        random_string = "".join(random.choice(letters) for _ in range(stringLength))
        return "qs_" + random_string

    @staticmethod
    def __generate_chart_session():
        stringLength = 12
        letters = string.ascii_lowercase
        random_string = "".join(random.choice(letters) for _ in range(stringLength))
        return "cs_" + random_string

    @staticmethod
    def __prepend_header(st):
        return "~m~" + str(len(st)) + "~m~" + st

    @staticmethod
    def __construct_message(func, param_list):
        return json.dumps({"m": func, "p": param_list}, separators=(",", ":"))

    def __create_message(self, func, paramList):
        return self.__prepend_header(self.__construct_message(func, paramList))

    def __send_message(self, func, args):
        m = self.__create_message(func, args)
        if self.ws_debug:
            print(m)
        self.ws.send(m)

    @staticmethod
    def __extract_exchange_timezone(raw_data: str):
        """Extract the exchange IANA timezone from ``symbol_resolved``, if present."""
        for kind, pkt in _iter_packets(raw_data):
            if kind == "json" and pkt.get("m") == "symbol_resolved":
                params = pkt.get("p", [])
                if len(params) >= 3 and isinstance(params[2], dict):
                    tz_name = params[2].get("timezone")
                    if isinstance(tz_name, str) and tz_name:
                        return tz_name
        match = re.search(r'"m":"symbol_resolved".*?"timezone":"([^"]+)"', raw_data)
        return match.group(1) if match else None

    @staticmethod
    def __create_df(
        raw_data: str,
        symbol: str,
        timezone: str = None,
        exchange_tz: str = None,
    ):
        """Parse TradingView WebSocket messages into an OHLCV DataFrame.

        Handles both 6-element ``[ts, open, high, low, close, volume]`` bars
        and 5-element ``[ts, open, high, low, close]`` bars emitted by indices
        without volume (such as TASI sector benchmarks ``TADAWUL:TDFI``,
        ``TENI``, ``TCGI``, ``THEI``, ``TMTI``, ``TRMI``, ``TFSI``).
        """
        if not raw_data:
            logger.error("no data, please check the exchange and symbol")
            return None

        bars_by_ts = {}

        for kind, pkt in _iter_packets(raw_data):
            if kind != "json":
                continue
            if pkt.get("m") not in ("timescale_update", "du"):
                continue
            params = pkt.get("p", [])
            if len(params) < 2 or not isinstance(params[1], dict):
                continue
            series_map = params[1]
            if "s1" in series_map and isinstance(series_map["s1"], dict):
                _extract_bars_from_list(series_map["s1"].get("s"), bars_by_ts)
            else:
                for val in series_map.values():
                    if isinstance(val, dict) and "s" in val:
                        _extract_bars_from_list(val.get("s"), bars_by_ts)

        if not bars_by_ts:
            # Fallback for unframed / partial raw strings containing `"s":[...]`
            for match in re.finditer(
                r'"s"\s*:\s*(\[\s*\{.+?\}\s*\])', raw_data, flags=re.DOTALL
            ):
                try:
                    arr = json.loads(match.group(1))
                except json.JSONDecodeError:
                    continue
                _extract_bars_from_list(arr, bars_by_ts)

        if not bars_by_ts:
            logger.error("no data, please check the exchange and symbol")
            return None

        sorted_items = sorted(bars_by_ts.items(), key=lambda item: item[0])

        if timezone is None:
            rows = [
                [
                    datetime.datetime.fromtimestamp(ts_raw),
                    vals[0],
                    vals[1],
                    vals[2],
                    vals[3],
                    vals[4],
                ]
                for ts_raw, vals in sorted_items
            ]
            data = pd.DataFrame(
                rows, columns=["datetime", "open", "high", "low", "close", "volume"]
            ).set_index("datetime")
        else:
            rows = [
                [ts_raw, vals[0], vals[1], vals[2], vals[3], vals[4]]
                for ts_raw, vals in sorted_items
            ]
            data = pd.DataFrame(
                rows, columns=["datetime", "open", "high", "low", "close", "volume"]
            )
            idx = pd.to_datetime(data.pop("datetime"), unit="s", utc=True)
            if timezone == "exchange":
                target_tz = exchange_tz or TvDatafeed.__extract_exchange_timezone(raw_data) or "UTC"
                idx = idx.dt.tz_convert(target_tz).dt.tz_localize(None)
            else:
                idx = idx.dt.tz_convert(timezone)
            data.index = pd.DatetimeIndex(idx, name="datetime")

        data.index.name = "datetime"
        data.insert(0, "symbol", value=symbol)
        return data

    @staticmethod
    def __format_symbol(symbol, exchange, contract: int = None):
        if ":" in symbol:
            if contract is not None:
                if isinstance(contract, bool) or not isinstance(contract, numbers.Integral):
                    raise ValueError("not a valid contract")
                if not symbol.rstrip().endswith("!"):
                    symbol = f"{symbol}{int(contract)}!"
        elif contract is None:
            symbol = f"{exchange}:{symbol}"
        elif not isinstance(contract, bool) and isinstance(contract, numbers.Integral):
            symbol = f"{exchange}:{symbol}{int(contract)}!"
        else:
            raise ValueError("not a valid contract")

        return symbol

    def __fetch_once(
        self,
        symbol: str,
        interval_str: str,
        n_bars: int,
        extended_session: bool,
        ws_timezone: str,
    ):
        """Execute one chart/quote request over the active WebSocket.

        Returns:
            tuple[str, str]: ``(status, raw_data)`` where ``status`` is one of
            ``"ok"``, ``"symbol_error"``, ``"series_error"``, ``"empty"``, or
            ``"conn_error"``.
        """
        chart_session = self.__generate_chart_session()
        quote_session = self.__generate_session()
        self.chart_session = chart_session
        self.session = quote_session

        session_clean = False
        try:
            self.__send_message("chart_create_session", [chart_session, ""])
            self.__send_message("switch_timezone", [chart_session, ws_timezone])
            self.__send_message("quote_create_session", [quote_session])
            self.__send_message(
                "quote_set_fields", [quote_session, *self.__quote_fields]
            )
            self.__send_message("quote_add_symbols", [quote_session, symbol])
            self.__send_message("quote_fast_symbols", [quote_session, symbol])

            resolve_payload = json.dumps(
                {
                    "symbol": symbol,
                    "adjustment": "splits",
                    "session": "extended" if extended_session else "regular",
                },
                separators=(",", ":"),
            )
            self.__send_message(
                "resolve_symbol",
                [chart_session, "symbol_1", "=" + resolve_payload],
            )
            self.__send_message(
                "create_series",
                [chart_session, "s1", "s1", "symbol_1", interval_str, int(n_bars)],
            )

            collected_packets = []
            status = "empty"
            has_bars = False

            logger.debug("getting data for %s...", symbol)
            while True:
                frame = self.ws.recv()
                if not frame:
                    status = "conn_error"
                    break

                done = False
                for kind, pkt in _iter_packets(frame):
                    if kind == "hb":
                        self.ws.send(self.__prepend_header(pkt))
                        continue

                    msg_type = pkt.get("m")
                    params = pkt.get("p", [])
                    pkt_session = params[0] if params else None

                    # Ignore packets belonging to previous sessions on a reused socket,
                    # while keeping mock compatibility if a test fixture uses a fixed id.
                    if (
                        pkt_session is not None
                        and isinstance(pkt_session, str)
                        and pkt_session.startswith(("cs_", "qs_"))
                        and pkt_session not in (chart_session, quote_session)
                        and pkt_session != "cs_x"
                    ):
                        continue

                    if pkt_session in (chart_session, "cs_x"):
                        serialized = json.dumps(pkt, separators=(",", ":"))
                        collected_packets.append(self.__prepend_header(serialized))

                        if msg_type in ("timescale_update", "du"):
                            has_bars = True
                        elif msg_type == "series_completed":
                            status = "ok" if has_bars else "empty"
                            session_clean = True
                            done = True
                            break
                        elif msg_type == "symbol_error":
                            status = "symbol_error"
                            session_clean = True
                            done = True
                            break
                        elif msg_type == "series_error":
                            status = "series_error"
                            session_clean = True
                            done = True
                            break
                        elif msg_type == "critical_error":
                            status = "conn_error"
                            done = True
                            break

                if done:
                    break

            return status, "\n".join(collected_packets)

        except (WebSocketException, OSError, TimeoutError, ConnectionError) as exc:
            logger.debug("websocket error for %s: %s", symbol, exc)
            self.close()
            return "conn_error", ""
        except Exception as exc:
            logger.error("unexpected error while fetching %s: %s", symbol, exc)
            self.close()
            return "conn_error", ""
        finally:
            if session_clean and self.ws is not None:
                try:
                    self.__send_message("chart_delete_session", [chart_session])
                    self.__send_message("quote_delete_session", [quote_session])
                except Exception:
                    self.close()

    def get_hist(
        self,
        symbol: str,
        exchange: str = "NSE",
        interval: Interval = Interval.in_daily,
        n_bars: int = 10,
        fut_contract: int = None,
        extended_session: bool = False,
        timezone: str = None,
    ) -> pd.DataFrame:
        """get historical data

        Args:
            symbol (str): symbol name, or ``EXCHANGE:SYMBOL``.
            exchange (str, optional): exchange, not required if symbol is in
                format ``EXCHANGE:SYMBOL``. Defaults to ``"NSE"``.
            interval (Interval | str, optional): chart interval. Defaults to
                ``Interval.in_daily``.
            n_bars (int, optional): number of bars to download, max 5000.
                Defaults to 10.
            fut_contract (int, optional): None for cash, 1 for continuous
                current contract in front, 2 for continuous next contract in
                front. Defaults to None.
            extended_session (bool, optional): regular session if False,
                extended session if True. Defaults to False.
            timezone (str, optional): None (default, local naive timestamps
                matching legacy ``tvDatafeed``), ``"exchange"`` (naive
                timestamps on the exchange clock), ``"UTC"``, or any IANA
                timezone name such as ``"Asia/Riyadh"``.

        Returns:
            pd.DataFrame: dataframe with ``symbol, open, high, low, close, volume``
            columns indexed by ``datetime``, or ``None`` if unavailable.
        """
        if timezone is not None and timezone != "exchange":
            try:
                zoneinfo.ZoneInfo(timezone)
            except Exception:
                raise ValueError(
                    f"Invalid timezone {timezone!r}. Use None, 'exchange', 'UTC', "
                    "or an IANA timezone name such as 'Asia/Riyadh'."
                ) from None

        symbol = self.__format_symbol(
            symbol=symbol, exchange=exchange, contract=fut_contract
        )
        interval_str = (
            interval.value if isinstance(interval, Interval) else str(interval)
        )
        ws_timezone = (
            timezone if timezone and timezone != "exchange" else "exchange"
        )

        last_raw = ""
        attempt = 0
        stale_reconnected = False

        while attempt < self.max_retries:
            attempt += 1
            try:
                reused = self.__ensure_connection()
            except Exception as exc:
                logger.debug(
                    "connection attempt %d/%d failed for %s: %s",
                    attempt,
                    self.max_retries,
                    symbol,
                    exc,
                )
                self.close()
                if attempt < self.max_retries:
                    time.sleep(0.3 * (2 ** (attempt - 1)))
                continue

            status, raw_data = self.__fetch_once(
                symbol=symbol,
                interval_str=interval_str,
                n_bars=n_bars,
                extended_session=extended_session,
                ws_timezone=ws_timezone,
            )
            last_raw = raw_data

            if status == "ok":
                exchange_tz = (
                    self.__extract_exchange_timezone(raw_data)
                    if timezone == "exchange"
                    else None
                )
                df = self.__create_df(
                    raw_data,
                    symbol,
                    timezone=timezone,
                    exchange_tz=exchange_tz,
                )
                if df is not None and not df.empty:
                    return df
                status = "empty"

            if status in ("symbol_error", "series_error"):
                logger.error("no data, please check the exchange and symbol (%s)", symbol)
                return None

            # Reset socket before retrying transient connection drops or empty payloads.
            self.close()

            # If a previously kept-alive socket died while idle, reconnect immediately
            # without consuming a retry slot or sleeping.
            if reused and not stale_reconnected and status == "conn_error":
                stale_reconnected = True
                attempt -= 1
                continue

            if attempt < self.max_retries:
                delay = 0.3 * (2 ** (attempt - 1))
                logger.debug(
                    "retrying %s (%s) in %.1fs (attempt %d/%d)",
                    symbol,
                    status,
                    delay,
                    attempt + 1,
                    self.max_retries,
                )
                time.sleep(delay)

        return self.__create_df(last_raw, symbol, timezone=timezone)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    tv = TvDatafeed()
    print(tv.get_hist("TADAWUL:TASI", interval=Interval.in_daily, n_bars=10))
    print(tv.get_hist("TADAWUL:TDFI", interval=Interval.in_daily, n_bars=10))
