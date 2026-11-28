from __future__ import annotations

import asyncio
import logging
import pickle
from collections.abc import Callable
from pathlib import Path
from typing import Any

import requests

from edge.core.interfaces import EdgeException
from edge.core.models import Instrument
from edge.core.utils import parse_date, parse_float, parse_int, today

logger = logging.getLogger("angel.broker.instrument_provider")

# Official Angel One scrip master endpoint
INSTRUMENT_DWNL_URL: str = (
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
)


class InstrumentProvider:
    """
    Self-contained instrument master loader, parser, and in-memory indexer.
    
    Features:
    - Completely decoupled from BrokerClient (no credentials/session required).
    - Non-blocking async loading via thread pool to keep the event loop responsive.
    - Double-checked asyncio.Lock ensuring single fetch during concurrent startup.
    - Automatic daily disk caching with pickle protocol 5 for fast cold starts.
    - Pure synchronous O(1) in-memory lookups for high-frequency queries.
    """

    def __init__(self, cache_dir: str = "var/data") -> None:
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)

        today_str = today().strftime("%Y%m%d")
        self.inst_cache_path = self.cache_dir / f"angel_instruments_{today_str}.cache.pkl"

        self._lock = asyncio.Lock()
        self._inst_loaded = False

        # In-memory indexes
        self._inst_by_token: dict[str, Instrument] = {}
        self._inst_by_exchange_symbol: dict[tuple[str, str], Instrument] = {}
        self._inst_options_by_contract: dict[tuple[str, str, str, int], list[Instrument]] = {}

    # ------------------------------------------------------------------
    # Asynchronous Initialization
    # ------------------------------------------------------------------

    async def load_instruments_async(self, force_refresh: bool = False) -> None:
        """
        Loads instruments from disk cache or downloads from Angel One.
        Runs heavy CPU/IO processing inside an executor thread.
        """
        if self._inst_loaded and not force_refresh:
            return

        async with self._lock:
            if self._inst_loaded and not force_refresh:
                return

            await asyncio.to_thread(self._sync_load, force_refresh)
            self._inst_loaded = True

    # ------------------------------------------------------------------
    # Synchronous Fast In-Memory Lookups (O(1))
    # ------------------------------------------------------------------

    def get_by_token(self, token: str) -> Instrument | None:
        """Returns the instrument for a given token string."""
        return self._inst_by_token.get(str(token).strip())

    def get_by_exchange_symbol(self, exchange: str, symbol: str) -> Instrument | None:
        """Returns the instrument for an exchange and trading symbol."""
        return self._inst_by_exchange_symbol.get((exchange.strip().upper(), symbol.strip().upper()))

    def get_options_by_contract(
        self, exchange: str, name: str, option_type: str, strike: int
    ) -> list[Instrument]:
        """Returns option instruments matching contract criteria."""
        return self._inst_options_by_contract.get(
            (exchange.strip().upper(), name.strip().upper(), option_type.strip().upper(), int(strike)),
            [],
        )

    def find_instruments(self, filter_func: Callable[[Instrument], bool]) -> list[Instrument]:
        """Filters all instruments matching the predicate."""
        return [inst for inst in self._inst_by_token.values() if filter_func(inst)]

    def find_instrument(self, filter_func: Callable[[Instrument], bool]) -> Instrument | None:
        """Finds the first instrument matching the predicate."""
        for inst in self._inst_by_token.values():
            if filter_func(inst):
                return inst
        return None

    # ------------------------------------------------------------------
    # Internal Engine (Offloaded to Worker Thread)
    # ------------------------------------------------------------------

    def _sync_load(self, force_refresh: bool) -> None:
        if self.inst_cache_path.exists() and not force_refresh:
            try:
                self._load_from_cache()
                logger.info(
                    "Loaded %d instruments from local cache (%s)",
                    len(self._inst_by_token),
                    self.inst_cache_path.name,
                )
                return
            except Exception as exc:
                logger.warning("Corrupt or outdated cache file. Fetching fresh dump: %s", exc)

        self._download_and_cache_instruments()

    def _load_from_cache(self) -> None:
        with open(self.inst_cache_path, "rb") as f:
            data = pickle.load(f)
            self._inst_by_token = data.get("by_token", {})
            self._inst_by_exchange_symbol = data.get("by_exchange_symbol", {})
            self._inst_options_by_contract = data.get("by_contract", {})

    def _download_and_cache_instruments(self) -> None:
        logger.info("Downloading master scrip dump from Angel API...")
        try:
            with requests.get(INSTRUMENT_DWNL_URL, timeout=45) as resp:
                resp.raise_for_status()
                raw_records = resp.json()

            if not isinstance(raw_records, list):
                raise ValueError("Received invalid format: expected a list of instruments")

            logger.info("Indexing %d raw instrument records...", len(raw_records))
            self._process_instruments(raw_records)
            self._save_to_cache()
            logger.info("Master scrips indexed successfully. Total tokens: %d", len(self._inst_by_token))

        except Exception as exc:
            logger.exception("Failed to download/parse Angel master scrips: %s", exc)
            raise EdgeException(f"Failed to initialize Angel instruments: {exc}") from exc

    def _process_instruments(self, records: list[dict[str, Any]]) -> None:
        token_map: dict[str, Instrument] = {}
        symbol_map: dict[tuple[str, str], Instrument] = {}
        contract_map: dict[tuple[str, str, str, int], list[Instrument]] = {}

        for raw in records:
            if not isinstance(raw, dict):
                continue
            try:
                inst = self._parse_instrument(raw)
                token_map[inst.token] = inst
                symbol_map[(inst.exchange.upper(), inst.symbol.upper())] = inst

                if (
                    inst.instrument_type in {"OPTIDX", "OPTSTK"}
                    and inst.strike is not None
                    and inst.option_type
                ):
                    key = (
                        inst.exchange.upper(),
                        inst.name.upper(),
                        inst.option_type.upper(),
                        int(inst.strike),
                    )
                    contract_map.setdefault(key, []).append(inst)

            except Exception:
                continue

        # Atomic assignment to prevent race conditions during reads
        self._inst_by_token = token_map
        self._inst_by_exchange_symbol = symbol_map
        self._inst_options_by_contract = contract_map

    def _parse_instrument(self, raw: dict[str, Any]) -> Instrument:
        symbol = str(raw.get("symbol", "")).strip()
        instrument_type = str(raw.get("instrumenttype", "")).strip()

        strike_raw = parse_float(raw.get("strike"), default=0.0)
        strike: float | None = None
        option_type: str | None = None

        if strike_raw > 0 and instrument_type in {"OPTIDX", "OPTSTK"}:
            # Angel One divides strikes by 100 in the scrip master file
            strike = strike_raw / 100.0
            if symbol.endswith("CE"):
                option_type = "CE"
            elif symbol.endswith("PE"):
                option_type = "PE"

        expiry_str = str(raw.get("expiry", "")).strip()
        expiry_date = parse_date(expiry_str, "%d%b%Y") if expiry_str else None

        # Angel One stores tick_size in paise (e.g., "5.000000" -> 0.05, "1.000000" -> 0.01)
        tick_raw = parse_float(raw.get("tick_size"), default=5.0)
        tick_size = round(tick_raw / 100.0, 6) if tick_raw > 0 else 0.05

        return Instrument(
            exchange=str(raw.get("exch_seg", "")).strip(),
            symbol=symbol,
            token=str(raw.get("token", "")).strip(),
            instrument_type=instrument_type,
            name=str(raw.get("name", "")).strip(),
            option_type=option_type,
            expiry=expiry_date,
            strike=strike,
            lot_size=parse_int(raw.get("lotsize"), default=1),
            tick_size=tick_size,
        )

    def _save_to_cache(self) -> None:
        self._cleanup_old_cache()
        try:
            with open(self.inst_cache_path, "wb") as f:
                pickle.dump(
                    {
                        "by_token": self._inst_by_token,
                        "by_exchange_symbol": self._inst_by_exchange_symbol,
                        "by_contract": self._inst_options_by_contract,
                    },
                    f,
                    protocol=pickle.HIGHEST_PROTOCOL,
                )
        except Exception as exc:
            logger.error("Failed saving instrument cache to disk: %s", exc)

    def _cleanup_old_cache(self) -> None:
        for old_file in self.cache_dir.glob("angel_instruments_*.cache.pkl"):
            if old_file != self.inst_cache_path:
                try:
                    old_file.unlink()
                except OSError:
                    pass