"""Tests for the `inspect-export` command."""

import json

import pytest
from click.testing import CliRunner

gpd = pytest.importorskip("geopandas")
pytest.importorskip("pyarrow")
pytest.importorskip("pyogrio")
from shapely.geometry import Point  # noqa: E402

from sfeos_tools.cli import cli  # noqa: E402

FEATURES = [
    {
        "type": "Feature",
        "id": "item-1",
        "collection": "test-col",
        "geometry": {"type": "Point", "coordinates": [1.0, 2.0]},
        "properties": {"eo:cloud_cover": 10.0, "private": "x"},
    },
    {
        "type": "Feature",
        "id": "item-2",
        "collection": "test-col",
        "geometry": {"type": "Point", "coordinates": [3.0, 4.0]},
        "properties": {"eo:cloud_cover": 20.0, "private": "y"},
    },
]


@pytest.fixture
def gdf():
    return gpd.GeoDataFrame(
        {
            "id": ["item-1", "item-2"],
            "collection": ["test-col", "test-col"],
            "properties": [{"a": 1}, {"a": 2}],
            "geometry": [Point(1.0, 2.0), Point(3.0, 4.0)],
        },
        crs="OGC:CRS84",
    )


def test_parquet(tmp_path, gdf):
    f = tmp_path / "items.parquet"
    gdf.to_parquet(f)
    result = CliRunner().invoke(cli, ["inspect-export", str(f)])
    assert result.exit_code == 0, result.output
    assert "rows: 2" in result.output
    assert "Polygon" not in result.output
    assert "Point x2" in result.output
    assert "item-1" in result.output


def test_parquet_columns_only(tmp_path, gdf):
    f = tmp_path / "items.parquet"
    gdf.to_parquet(f)
    result = CliRunner().invoke(cli, ["inspect-export", str(f), "--columns"])
    assert result.exit_code == 0
    assert "geometry: geometry" in result.output


def test_fgb(tmp_path, gdf):
    f = tmp_path / "items.fgb"
    gdf.to_file(f, driver="FlatGeobuf")
    result = CliRunner().invoke(cli, ["inspect-export", str(f)])
    assert result.exit_code == 0, result.output
    assert "rows: 2" in result.output


def test_ndjson_keeps_root_keys(tmp_path):
    f = tmp_path / "items.ndjson"
    f.write_text("\n".join(json.dumps(feat) for feat in FEATURES) + "\n")
    result = CliRunner().invoke(cli, ["inspect-export", str(f)])
    assert result.exit_code == 0, result.output
    assert "rows: 2" in result.output
    assert "CRS: OGC:CRS84" in result.output
    # root-level keys survive (not just flattened properties)
    assert "item-1" in result.output
    assert "test-col" in result.output


def test_unknown_extension_aborts(tmp_path):
    f = tmp_path / "items.csv"
    f.write_text("a,b\n1,2\n")
    result = CliRunner().invoke(cli, ["inspect-export", str(f)])
    assert result.exit_code != 0
    assert "Unrecognized extension" in result.output
