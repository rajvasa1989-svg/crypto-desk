"""Layer 3: Zero-edit dynamic plugin discovery, fault-isolated loading, and safe-drain hot-swap."""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgspec

from core.models import ExitPlan
from strategy.base import BaseStrategy, Strategy, StrategyRegistry
from strategy.manifest import StrategyManifest, load_manifest_toml, validate_manifest

logger = logging.getLogger(__name__)

DEFAULT_PLUGINS_DIR: Path = Path(__file__).resolve().parent / "plugins"


class UnderlyingBinding(msgspec.Struct, frozen=True):
    """Live contract binding for one underlying symbol (Perpetual Futures + optional ATM Options)."""

    underlying: str
    perp_key: str = ""
    ce_key: str = ""
    pe_key: str = ""
    qty: int = 1
    perp_qty: int = 1


class CartridgeRecord(msgspec.Struct):
    """Runtime status record for one discovered strategy cartridge."""

    strategy_id: str
    manifest: StrategyManifest
    module_path: str
    manifest_path: str
    mtime_ns: int
    state: str  # ACTIVE | DRAINING | DISABLED | UNBOUND | ERROR
    error: str = ""
    binding: UnderlyingBinding | None = None


class ReconcileResult(msgspec.Struct, frozen=True):
    """Summary of state transitions produced by one DynamicPluginManager.reconcile() pass."""

    loaded: tuple[str, ...] = ()
    reloaded: tuple[str, ...] = ()
    draining: tuple[str, ...] = ()
    unregistered: tuple[str, ...] = ()
    errors: dict[str, str] = msgspec.field(default_factory=dict)

    @property
    def has_changes(self) -> bool:
        return bool(self.loaded or self.reloaded or self.draining or self.unregistered or self.errors)


def _infer_underlying_from_name(stem: str) -> str:
    prefix = stem.lower().split("_", 1)[0]
    mapping = {
        "btc": "BTC",
        "eth": "ETH",
        "sol": "SOL",
        "xrp": "XRP",
        "doge": "DOGE",
        "zec": "ZEC",
        "ltc": "LTC",
        "aave": "AAVE",
        "xaut": "XAUT",
        "gold": "XAUT",
        "slvon": "SLVON",
        "silver": "SLVON",
        "crude": "CRUDE",
    }
    return mapping.get(prefix, "")


def _file_mtime_ns(py_path: Path, toml_path: Path | None) -> int:
    mt = py_path.stat().st_mtime_ns
    if toml_path is not None and toml_path.is_file():
        mt = max(mt, toml_path.stat().st_mtime_ns)
    return mt


def _load_module_from_path(py_path: Path, cache_tag: str) -> Any:
    mod_name = f"_crypto_cartridge_{cache_tag}"
    spec = importlib.util.spec_from_file_location(mod_name, py_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot build module spec for {py_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _resolve_strategy_class(module: Any, entry_class: str) -> type[Any]:
    if entry_class:
        cls = getattr(module, entry_class, None)
        if cls is None or not inspect.isclass(cls):
            raise ValueError(f"Entry class '{entry_class}' not found in {module.__file__}")
        return cls

    candidates: list[type[Any]] = []
    for _, obj in inspect.getmembers(module, inspect.isclass):
        if obj.__module__ != module.__name__:
            continue
        if issubclass(obj, BaseStrategy) and obj is not BaseStrategy:
            candidates.append(obj)
        elif isinstance(obj, type) and all(hasattr(obj, m) for m in ("on_tick", "on_candle", "on_book")):
            candidates.append(obj)
    if len(candidates) != 1:
        raise ValueError(
            f"Expected 1 strategy class in {module.__file__}, found {len(candidates)}; "
            "specify entry_class in manifest.toml"
        )
    return candidates[0]


def _instantiate_strategy(
    cls: type[Any],
    manifest: StrategyManifest,
    binding: UnderlyingBinding,
    params: dict[str, Any],
    exit_plan_overrides: dict[str, float | int] | None = None,
) -> Strategy:
    sig = inspect.signature(cls.__init__)
    accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
    valid_keys = set(sig.parameters.keys()) - {"self"}
    base_kwargs: dict[str, Any] = {
        "strategy_id": manifest.strategy_id,
        "underlying": manifest.underlying,
        "instrument_type": manifest.instrument_type,
        "perp_key": binding.perp_key,
        "ce_key": binding.ce_key,
        "pe_key": binding.pe_key,
        "qty": binding.perp_qty if manifest.instrument_type == "FUTURES" else binding.qty,
    }
    kwargs: dict[str, Any] = {}
    for k, v in base_kwargs.items():
        if accepts_var_kw or k in valid_keys:
            kwargs[k] = v
    for k, v in params.items():
        if accepts_var_kw or k in valid_keys:
            kwargs[k] = v
    if exit_plan_overrides and (accepts_var_kw or "exit_plan" in valid_keys):
        base_ep = getattr(cls, "DEFAULT_EXIT_PLAN", None)
        if isinstance(base_ep, ExitPlan):
            merged = {
                "sl_pct": base_ep.sl_pct,
                "target_pct": base_ep.target_pct,
                "trail_activate_pct": base_ep.trail_activate_pct,
                "trail_step_pct": base_ep.trail_step_pct,
                "max_hold_min": base_ep.max_hold_min,
                "max_spread_bps": base_ep.max_spread_bps,
                "auto_be_r": base_ep.auto_be_r,
                "min_top_book_qty": base_ep.min_top_book_qty,
                "partial_tp_r": base_ep.partial_tp_r,
                "partial_tp_frac": base_ep.partial_tp_frac,
                **exit_plan_overrides,
            }
        else:
            merged = dict(exit_plan_overrides)
        kwargs["exit_plan"] = msgspec.convert(merged, type=ExitPlan, strict=False)
    instance = cls(**kwargs)
    if not isinstance(instance, Strategy):
        raise TypeError(f"{cls.__name__} does not satisfy Strategy Protocol")
    return instance


class DynamicPluginManager:
    """Discovers, validates, loads, hot-reloads, and safely drains strategy cartridges."""

    def __init__(
        self,
        registry: StrategyRegistry,
        *,
        plugins_dir: Path | None = None,
        has_open_position: Callable[[str], bool] | None = None,
    ) -> None:
        self.registry = registry
        self.plugins_dir = Path(plugins_dir) if plugins_dir is not None else DEFAULT_PLUGINS_DIR
        self._has_open_position = has_open_position or (lambda _sid: False)
        self._bindings: dict[str, UnderlyingBinding] = {}
        self._records: dict[str, CartridgeRecord] = {}

    def bind_underlying(
        self,
        underlying: str,
        *,
        perp_key: str = "",
        ce_key: str = "",
        pe_key: str = "",
        qty: int = 1,
        perp_qty: int = 1,
    ) -> list[str]:
        """Bind live contract keys for an underlying and reconcile matching plugins."""
        sym = underlying.strip().upper()
        self._bindings[sym] = UnderlyingBinding(
            underlying=sym,
            perp_key=perp_key,
            ce_key=ce_key,
            pe_key=pe_key,
            qty=qty,
            perp_qty=perp_qty,
        )
        self.reconcile()
        return sorted(
            sid for sid, rec in self._records.items() if rec.state == "ACTIVE" and rec.manifest.underlying == sym
        )

    def _discover_standalone_toml_manifests(
        self, found: dict[str, tuple[Path, Path | None, int]]
    ) -> None:
        engines_path = self.plugins_dir / "_engines.py"
        if not engines_path.is_file():
            engines_path = Path(__file__).resolve().parent / "plugins" / "_engines.py"
        if not engines_path.is_file():
            return
        for entry in sorted(self.plugins_dir.iterdir()):
            name = entry.name
            if name.startswith("_") or name.startswith(".") or not entry.is_file() or entry.suffix != ".toml":
                continue
            if entry.stem not in found:
                found[entry.stem] = (engines_path, entry, _file_mtime_ns(engines_path, entry))

    def discover_on_disk(self) -> dict[str, tuple[Path, Path | None, int]]:
        found: dict[str, tuple[Path, Path | None, int]] = {}
        if not self.plugins_dir.is_dir():
            return found

        for entry in sorted(self.plugins_dir.iterdir()):
            name = entry.name
            if name.startswith("_") or name.startswith(".") or name == "snapshots":
                continue
            if entry.is_dir():
                py_path = entry / "plugin.py"
                toml_path = entry / "manifest.toml"
                if py_path.is_file():
                    t_path = toml_path if toml_path.is_file() else None
                    found[entry.name] = (py_path, t_path, _file_mtime_ns(py_path, t_path))
            elif entry.is_file() and entry.suffix == ".py":
                toml_candidate = entry.with_suffix(".toml")
                t_path = toml_candidate if toml_candidate.is_file() else None
                found[entry.stem] = (entry, t_path, _file_mtime_ns(entry, t_path))

        self._discover_standalone_toml_manifests(found)
        return found

    def _drain_or_unregister(
        self,
        sid: str,
        *,
        deleted_from_disk: bool,
        draining_out: list[str],
        unregistered_out: list[str],
    ) -> None:
        if self._has_open_position(sid):
            if self.registry.get(sid) is not None:
                self.registry.set_enabled(sid, False)
            rec = self._records.get(sid)
            if rec is not None:
                rec.state = "DRAINING"
            draining_out.append(sid)
            return

        if self.registry.get(sid) is not None:
            self.registry.unregister(sid)
            unregistered_out.append(sid)
        if deleted_from_disk:
            self._records.pop(sid, None)
        else:
            rec = self._records.get(sid)
            if rec is not None:
                rec.state = "DISABLED"

    def _load_manifest_for_entry(
        self,
        key: str,
        py_path: Path,
        toml_path: Path | None,
        mtime_ns: int,
    ) -> tuple[StrategyManifest, Any | None]:
        if toml_path is not None:
            return load_manifest_toml(toml_path), None

        module = _load_module_from_path(py_path, f"{key}_{mtime_ns}")
        raw_manifest = getattr(module, "MANIFEST", None)
        if isinstance(raw_manifest, StrategyManifest):
            return validate_manifest(raw_manifest), module
        if isinstance(raw_manifest, dict):
            return validate_manifest(msgspec.convert(raw_manifest, type=StrategyManifest, strict=False)), module

        underlying = getattr(module, "UNDERLYING", "") or _infer_underlying_from_name(key)
        if not underlying:
            raise ValueError(f"Plugin {py_path.name} has no .toml manifest, MANIFEST, or UNDERLYING")
        return (
            validate_manifest(StrategyManifest(strategy_id=key, underlying=underlying)),
            module,
        )

    @staticmethod
    def _restore_history(old: Any, new: Any, *, same_params: bool) -> None:
        # Dynamic modules have fresh class identities on every code reload.
        identity = ("underlying", "instrument_type", "perp_key", "timeframe_sec")
        if type(old).__name__ != type(new).__name__ or any(
            getattr(old, key, None) != getattr(new, key, None) for key in identity
        ):
            return
        histories = ["_candles", "_basis_hist", "_funding_hist", "_oi_hist", "_eth_closes", "_btc_closes"]
        if same_params:
            histories.extend(("_bw_hist", "_cx_spread_hist", "_range_hist", "_ret_hist"))
            if hasattr(old, "_squeeze_bars_ago") and hasattr(new, "_squeeze_bars_ago"):
                new._squeeze_bars_ago = old._squeeze_bars_ago
        for name in histories:
            source, dest = getattr(old, name, None), getattr(new, name, None)
            if source is not None and dest is not None and source is not dest:
                dest.clear()
                dest.extend(source)
        if hasattr(old, "_bars_since_signal") and hasattr(new, "_bars_since_signal"):
            new._bars_since_signal = old._bars_since_signal

    @staticmethod
    def _resolve_cartridge_module(
        sid: str,
        py_path: Path,
        mtime_ns: int,
        preloaded_mod: Any | None,
        shared_mod_cache: dict[tuple[str, int], Any],
    ) -> Any:
        if preloaded_mod is not None:
            return preloaded_mod
        if py_path.name == "_engines.py":
            eng_key = (str(py_path), py_path.stat().st_mtime_ns)
            module = shared_mod_cache.get(eng_key)
            if module is None:
                module = _load_module_from_path(py_path, f"_engines_{eng_key[1]}")
                shared_mod_cache[eng_key] = module
            return module
        return _load_module_from_path(py_path, f"{sid}_{mtime_ns}")

    def _activate_cartridge(
        self,
        manifest: StrategyManifest,
        binding: UnderlyingBinding,
        py_path: Path,
        toml_path: Path | None,
        mtime_ns: int,
        preloaded_mod: Any | None,
        shared_mod_cache: dict[tuple[str, int], Any],
        *,
        loaded: list[str],
        reloaded: list[str],
        errors: dict[str, str],
    ) -> None:
        sid = manifest.strategy_id
        try:
            module = self._resolve_cartridge_module(sid, py_path, mtime_ns, preloaded_mod, shared_mod_cache)
            cls = _resolve_strategy_class(module, manifest.entry_class)
            strategy_obj = _instantiate_strategy(cls, manifest, binding, manifest.params, manifest.exit_plan)
            old_obj = self.registry.get(sid)
            if old_obj is not None:
                prev = self._records.get(sid)
                self._restore_history(
                    old_obj, strategy_obj, same_params=prev is not None and prev.manifest.params == manifest.params
                )
                self.registry.unregister(sid)
                self.registry.register(strategy_obj, enabled=True)
                reloaded.append(sid)
            else:
                self.registry.register(strategy_obj, enabled=True)
                loaded.append(sid)
            self._records[sid] = CartridgeRecord(
                strategy_id=sid,
                manifest=manifest,
                module_path=str(py_path),
                manifest_path=str(toml_path) if toml_path else "",
                mtime_ns=mtime_ns,
                state="ACTIVE",
                binding=binding,
            )
        except Exception as exc:
            errors[sid] = str(exc)
            if self.registry.get(sid) is not None:
                if self._has_open_position(sid):
                    self.registry.set_enabled(sid, False)
                else:
                    self.registry.unregister(sid)
            self._records[sid] = CartridgeRecord(
                strategy_id=sid,
                manifest=manifest,
                module_path=str(py_path),
                manifest_path=str(toml_path) if toml_path else "",
                mtime_ns=mtime_ns,
                state="ERROR",
                error=str(exc),
            )

    def reconcile(self) -> ReconcileResult:
        disk_entries = self.discover_on_disk()
        loaded: list[str] = []
        reloaded: list[str] = []
        draining: list[str] = []
        unregistered: list[str] = []
        errors: dict[str, str] = {}
        seen_sids: set[str] = set()
        shared_mod_cache: dict[tuple[str, int], Any] = {}

        for key, (py_path, toml_path, mtime_ns) in disk_entries.items():
            try:
                manifest, preloaded_mod = self._load_manifest_for_entry(key, py_path, toml_path, mtime_ns)
            except Exception as exc:
                errors[key] = str(exc)
                self._drain_or_unregister(
                    key, deleted_from_disk=False, draining_out=draining, unregistered_out=unregistered
                )
                fallback = StrategyManifest(strategy_id=key, underlying="UNKNOWN", enabled=False)
                self._records[key] = CartridgeRecord(
                    strategy_id=key,
                    manifest=fallback,
                    module_path=str(py_path),
                    manifest_path=str(toml_path) if toml_path else "",
                    mtime_ns=mtime_ns,
                    state="ERROR",
                    error=str(exc),
                )
                seen_sids.add(key)
                continue

            sid = manifest.strategy_id
            seen_sids.add(sid)
            prev = self._records.get(sid)

            if not manifest.enabled or manifest.lifecycle_state in {"QUARANTINED", "DRAINING"}:
                self._records[sid] = CartridgeRecord(
                    strategy_id=sid,
                    manifest=manifest,
                    module_path=str(py_path),
                    manifest_path=str(toml_path) if toml_path else "",
                    mtime_ns=mtime_ns,
                    state="DISABLED",
                )
                self._drain_or_unregister(
                    sid,
                    deleted_from_disk=False,
                    draining_out=draining,
                    unregistered_out=unregistered,
                )
                continue

            binding = self._bindings.get(manifest.underlying)
            missing_keys = (
                binding is None
                or (manifest.instrument_type == "FUTURES" and not binding.perp_key)
                or (manifest.instrument_type == "OPTIONS" and (not binding.ce_key or not binding.pe_key))
            )
            if missing_keys or binding is None:
                self._drain_or_unregister(
                    sid, deleted_from_disk=False, draining_out=draining, unregistered_out=unregistered
                )
                self._records[sid] = CartridgeRecord(
                    strategy_id=sid,
                    manifest=manifest,
                    module_path=str(py_path),
                    manifest_path=str(toml_path) if toml_path else "",
                    mtime_ns=mtime_ns,
                    state="UNBOUND",
                )
                continue

            already_active = (
                prev is not None
                and prev.state == "ACTIVE"
                and prev.binding == binding
                and prev.mtime_ns == mtime_ns
                and self.registry.get(sid) is not None
            )
            if already_active:
                continue

            self._activate_cartridge(
                manifest,
                binding,
                py_path,
                toml_path,
                mtime_ns,
                preloaded_mod,
                shared_mod_cache,
                loaded=loaded,
                reloaded=reloaded,
                errors=errors,
            )

        for sid in sorted(set(self._records.keys()) - seen_sids):
            self._drain_or_unregister(
                sid,
                deleted_from_disk=True,
                draining_out=draining,
                unregistered_out=unregistered,
            )

        return ReconcileResult(
            loaded=tuple(sorted(loaded)),
            reloaded=tuple(sorted(reloaded)),
            draining=tuple(sorted(draining)),
            unregistered=tuple(sorted(unregistered)),
            errors=errors,
        )

    def records(self) -> dict[str, CartridgeRecord]:
        return dict(self._records)

    def status_snapshot(self) -> list[dict[str, Any]]:
        return [
            {
                "strategy_id": rec.strategy_id,
                "underlying": rec.manifest.underlying,
                "instrument_type": rec.manifest.instrument_type,
                "lifecycle_state": rec.manifest.lifecycle_state,
                "runtime_state": rec.state,
                "enabled": rec.manifest.enabled,
                "strike_spec": rec.manifest.strike_spec,
                "timeframes_sec": list(rec.manifest.timeframes_sec),
                "needs_book": rec.manifest.needs_book,
                "risk_group": rec.manifest.effective_risk_group,
                "exit_plan": dict(rec.manifest.exit_plan),
                "error": rec.error,
            }
            for rec in sorted(self._records.values(), key=lambda r: r.strategy_id)
        ]

    async def watch_loop(
        self,
        *,
        interval_sec: float = 2.0,
        on_change: Callable[[ReconcileResult], None] | None = None,
    ) -> None:
        log = logging.getLogger(__name__)
        while True:
            await asyncio.sleep(interval_sec)
            try:
                res = self.reconcile()
                if res.has_changes and on_change is not None:
                    on_change(res)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("DynamicPluginManager.watch_loop iteration failed; continuing")
