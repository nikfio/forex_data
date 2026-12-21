# -*- coding: utf-8 -*-
"""Typer CLI for managing exogenous macro series inside LocalDB/macro/."""

from pathlib import Path
from typing import List, Optional

import typer
import yaml

from forex_data.data_management.macro import (
    MACRO_FEATURE_NAMES,
    MACRO_SERIES_SPECS,
    MacroManagerDB,
)


def _load_default_data_path() -> str:
    """Resolve default data path from appconfig/data_config.yaml if present."""
    candidates = [
        Path(__file__).resolve().parent.parent / "appconfig" / "data_config.yaml",
        Path("appconfig/data_config.yaml"),
    ]
    for candidate in candidates:
        if candidate.exists() and candidate.is_file():
            try:
                cfg = yaml.safe_load(candidate.read_text(encoding="utf-8"))
                if isinstance(cfg, dict) and "DATA_PATH" in cfg:
                    return str(cfg["DATA_PATH"])
            except Exception:
                pass
    return "~/.database"


DEFAULT_DATA_PATH = _load_default_data_path()

app = typer.Typer(
    name="macro",
    help="Sync, inspect, and check exogenous macro yield/carry/risk series.",
    no_args_is_help=True,
)


def _parse_series_filter(series: Optional[List[str]]) -> Optional[List[str]]:
    """Expand repeatable/comma-separated series ID options."""
    if not series:
        return None
    out: List[str] = []
    for item in series:
        for part in str(item).split(","):
            cleaned = part.strip().upper()
            if cleaned:
                out.append(cleaned)
    return out or None


def _build_manager(
    data_path: str,
    secrets_file: Optional[Path],
) -> MacroManagerDB:
    """Instantiate MacroManagerDB with explicit CLI options."""
    return MacroManagerDB(
        data_path=data_path,
        secrets_file=secrets_file,
    )


@app.command(name="sync")
def sync_command(
    data_path: str = typer.Option(
        DEFAULT_DATA_PATH,
        "--data-path",
        "-d",
        help="Database root, HistoricalData, or LocalDB directory path.",
    ),
    start_date: str = typer.Option(
        "1999-01-01",
        "--start-date",
        help="Start date (YYYY-MM-DD, normalized to naive UTC).",
    ),
    end_date: str = typer.Option(
        "now",
        "--end-date",
        help="End date (YYYY-MM-DD or 'now', normalized to naive UTC).",
    ),
    series: Optional[List[str]] = typer.Option(
        None,
        "--series",
        "-s",
        help="Series ID filter (repeatable or comma-separated).",
    ),
    secrets_file: Optional[Path] = typer.Option(
        None,
        "--secrets-file",
        help="Optional 0600/0400 JSON or .env file with STLOUIS_FRED_KEY.",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        help="Re-download full history instead of incremental overlap sync.",
    ),
) -> None:
    """Download/update official macro series atomically into LocalDB/macro/."""
    selected = _parse_series_filter(series)
    if selected:
        unknown = [s for s in selected if s not in MACRO_SERIES_SPECS]
        if unknown:
            typer.secho(
                f"Unknown series IDs: {', '.join(unknown)}. "
                f"Valid: {', '.join(MACRO_SERIES_SPECS.keys())}",
                fg=typer.colors.RED,
                err=True,
            )
            raise typer.Exit(code=1)

    mgr = _build_manager(data_path=data_path, secrets_file=secrets_file)
    typer.secho(
        f"Syncing macro series into {mgr.macro_dir} "
        f"(FRED key configured: {mgr.fred_api_key is not None})",
        fg=typer.colors.BLUE,
    )
    results = mgr.sync_all(
        start_date=start_date,
        end_date=end_date,
        series_ids=selected,
        force=force,
    )
    errors = 0
    for sid, info in results.items():
        if "error" in info:
            errors += 1
            typer.secho(
                f"  [ERROR] {sid}: {info['error']}",
                fg=typer.colors.RED,
                err=True,
            )
        else:
            typer.secho(
                f"  [OK] {sid:12s} rows={info['row_count']:6d} "
                f"range={info['min_obs_date']}..{info['max_obs_date']} "
                f"src={info['source_used']}",
                fg=typer.colors.GREEN,
            )
    if errors > 0:
        raise typer.Exit(code=1)


@app.command(name="status")
def status_command(
    data_path: str = typer.Option(
        DEFAULT_DATA_PATH,
        "--data-path",
        "-d",
        help="Database root, HistoricalData, or LocalDB directory path.",
    ),
    secrets_file: Optional[Path] = typer.Option(
        None,
        "--secrets-file",
        help="Optional 0600/0400 JSON or .env file with STLOUIS_FRED_KEY.",
    ),
) -> None:
    """Display local coverage, row counts, and sync timestamps."""
    mgr = _build_manager(data_path=data_path, secrets_file=secrets_file)
    info = mgr.status()
    typer.secho(
        f"Macro DB: {info['macro_dir']} | "
        f"FRED key configured: {info['fred_key_configured']}",
        fg=typer.colors.CYAN,
        bold=True,
    )
    for sid, entry in info["series"].items():
        tag = "OK" if entry["exists"] else "MISSING"
        color = typer.colors.GREEN if entry["exists"] else typer.colors.YELLOW
        min_d = (entry["min_obs_date"] or "-")[:10]
        max_d = (entry["max_obs_date"] or "-")[:10]
        typer.secho(
            f"  [{tag:7s}] {sid:12s} rows={entry['row_count']:6d} "
            f"{min_d}..{max_d} lag={entry['pub_lag_hours']:4.1f}h "
            f"src={entry['source_used'] or '-'}",
            fg=color,
        )


@app.command(name="inspect")
def inspect_command(
    as_of: str = typer.Option(
        "now",
        "--as-of",
        help="Timestamp to inspect causally (ISO string or 'now', naive UTC).",
    ),
    data_path: str = typer.Option(
        DEFAULT_DATA_PATH,
        "--data-path",
        "-d",
        help="Database root, HistoricalData, or LocalDB directory path.",
    ),
    secrets_file: Optional[Path] = typer.Option(
        None,
        "--secrets-file",
        help="Optional 0600/0400 JSON or .env file with STLOUIS_FRED_KEY.",
    ),
) -> None:
    """Inspect causal raw values and the 9 bounded macro features as of --as-of."""
    mgr = _build_manager(data_path=data_path, secrets_file=secrets_file)
    raw = mgr.get_raw_asof(as_of)
    feats = mgr.get_macro_features_asof(as_of)
    typer.secho(f"Causal Macro Snapshot as_of={as_of} (naive UTC)", bold=True)
    typer.secho("Raw series:", fg=typer.colors.CYAN)
    for sid, item in raw.items():
        if item is None:
            typer.echo(f"  {sid:12s}: None")
        else:
            obs_d = item["obs_date"][:10]
            avail_d = item["available_at_utc"][:16]
            typer.echo(
                f"  {sid:12s}: {item['value']:8.4f} "
                f"(obs={obs_d}, avail={avail_d}Z)"
            )
    typer.secho("Feature vector (9D, [-1, 1] float32):", fg=typer.colors.CYAN)
    for name, val in zip(MACRO_FEATURE_NAMES, feats):
        typer.echo(f"  {name:24s}: {float(val):+.6f}")


if __name__ == "__main__":
    app()
