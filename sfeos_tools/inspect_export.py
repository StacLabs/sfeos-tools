"""Inspect files produced by the SFEOS `?f=` export endpoint.

SFEOS delegates `?f=parquet|fgb|ndjson` on search endpoints to the
sfeos-exporter sidecar, which materializes the result set as a downloadable
file. This module gives a quick look at those files — schema, row count, CRS,
geometry types and a row sample — via geopandas.
"""

import json
import os

import click

# Nested STAC columns that drown a table preview; --full shows everything.
_BULKY_COLUMNS = {"properties", "assets", "links", "stac_extensions", "bbox"}


def _load(path: str):
    """Read an export file into a GeoDataFrame by extension."""
    try:
        import geopandas as gpd
    except ImportError:
        click.secho(
            "geopandas is required for inspect-export. Install with:\n"
            "  pip install 'sfeos-tools[export]'",
            fg="red",
            err=True,
        )
        raise click.Abort()

    lower = path.lower()
    if lower.endswith(".parquet"):
        return gpd.read_parquet(path)
    if lower.endswith((".fgb", ".flatgeobuf")):
        return gpd.read_file(path)
    if lower.endswith((".ndjson", ".jsonl")):
        with open(path) as f:
            features = [json.loads(line) for line in f if line.strip()]
        gdf = gpd.GeoDataFrame.from_features(features)
        # from_features flattens properties but drops feature-level root keys.
        for key in ("id", "collection", "type", "stac_version"):
            if key not in gdf.columns:
                gdf[key] = [feat.get(key) for feat in features]
        # STAC geometries are WGS84/CRS84 by definition.
        return gdf if gdf.crs else gdf.set_crs("OGC:CRS84")
    click.secho(
        f"Unrecognized extension on {path} (expected .parquet, .fgb or .ndjson)",
        fg="red",
        err=True,
    )
    raise click.Abort()


def run_inspect_export(path: str, head: int, show_columns: bool, full: bool) -> None:
    """Print a summary and sample rows of an exported STAC item file."""
    import pandas as pd

    gdf = _load(path)

    size = os.path.getsize(path)
    click.echo(f"{path} ({size / 1024:.0f} KiB)")
    click.echo(f"rows: {len(gdf)}  columns: {len(gdf.columns)}")
    click.echo(f"CRS: {gdf.crs}")

    if hasattr(gdf, "geometry"):
        counts = gdf.geometry.geom_type.value_counts()
        click.echo("geometry: " + ", ".join(f"{k} x{v}" for k, v in counts.items()))
        click.echo(
            "total bounds: " + str([round(float(v), 4) for v in gdf.total_bounds])
        )
    else:
        click.echo("geometry: no active geometry column")

    click.echo("\ncolumns:")
    for name, dtype in gdf.dtypes.items():
        click.echo(f"  {name}: {dtype}")

    if show_columns:
        return

    view = gdf if full else gdf.drop(columns=_BULKY_COLUMNS & set(gdf.columns))
    click.echo("")
    with pd.option_context(
        "display.max_columns", 40, "display.width", 250, "display.max_colwidth", 60
    ):
        click.echo(view.to_string() if full else view.head(head).to_string())
