"""The `damlive_stix` DataAdapter input type: reads `.stix` files as bytes, with the
metadata in DamLive's file names.

These tests import nothing that needs d-geolib: the adapter reads the source only, the
DamLive module reads the format.
"""

import shutil
from pathlib import Path

import pandas as pd
import pytest

from toolbox_continu_inzicht.base.config import Config
from toolbox_continu_inzicht.base.data_adapter import DataAdapter

CALC = Path("WV2030_Purmer.Calc_tests_sets")
INPUT_PROFILE = Path("WV2030_Purmer.geometries2D") / "PU0013_87074-1_DWP001.stix"
DAMLIVE_RESULTS = [
    "Stability/Bishop/Dik(dike)_Loc(PU0013_87074-1_DWP001)_Stp(0)_Mdl(Bishop)_2024-11-06T07_00_00_Pro(PU0013_87074-1_DWP001_stix)_result",
    "Stability/Bishop/Dik(dike)_Loc(PU0013_87074-1_DWP001)_Stp(1)_Mdl(Bishop)_2024-11-06T08_00_00_Pro(PU0013_87074-1_DWP001_stix)_result",
    "Stability/UpliftVan/Dik(dike)_Loc(PU0021_87074-1_DWP002)_Stp(0)_Mdl(UpliftVan)_2024-11-06T07_00_00_Pro(PU0021_87074-1_DWP002_stix)_result",
    "Stability/UpliftVan/Dik(dike)_Loc(PU0021_87074-1_DWP002)_Stp(1)_Mdl(UpliftVan)_2024-11-06T08_00_00_Pro(PU0021_87074-1_DWP002_stix)_result",
]
METADATA = ["location", "timestamp", "step", "calculation_model"]


def load(rootdir: Path, path: Path | str) -> pd.DataFrame:
    """Load `path` through the DataAdapter entry of type `damlive_stix`."""
    config = Config(
        config_path=Path(__file__).parent
        / "data_sets"
        / "run_damlive"
        / "test_damlive_stix_to_tables.yaml"
    )
    config.lees_config()
    config.global_variables["rootdir"] = rootdir
    data_adapter = DataAdapter(config)
    with data_adapter.temporary_adapter_config("damlive_results", {"path": str(path)}):
        return data_adapter.input("damlive_results")


def test_calc_folder_gives_one_row_per_stix_file(run_damlive_dir):
    before = sorted(p.relative_to(run_damlive_dir) for p in run_damlive_dir.rglob("*"))

    df = load(run_damlive_dir, CALC)

    assert list(df.columns) == ["stix_name", "stix_path", "content", *METADATA]
    assert df["stix_name"].tolist() == DAMLIVE_RESULTS
    for row in df.itertuples():
        stix = run_damlive_dir / CALC / f"{row.stix_name}.stix"
        assert row.stix_path == str(stix)
        assert isinstance(row.content, bytes)
        assert row.content == stix.read_bytes()
    # nothing is extracted
    after = sorted(p.relative_to(run_damlive_dir) for p in run_damlive_dir.rglob("*"))
    assert after == before


def test_damlive_names_give_their_metadata(run_damlive_dir):
    df = load(run_damlive_dir, CALC)

    assert list(df[METADATA].itertuples(index=False, name=None)) == [
        ("PU0013_87074-1_DWP001", pd.Timestamp("2024-11-06T07:00"), 0, "Bishop"),
        ("PU0013_87074-1_DWP001", pd.Timestamp("2024-11-06T08:00"), 1, "Bishop"),
        ("PU0021_87074-1_DWP002", pd.Timestamp("2024-11-06T07:00"), 0, "UpliftVan"),
        ("PU0021_87074-1_DWP002", pd.Timestamp("2024-11-06T08:00"), 1, "UpliftVan"),
    ]


def test_single_file_is_named_by_its_file_name(run_damlive_dir):
    df = load(run_damlive_dir, INPUT_PROFILE)

    assert df["stix_name"].tolist() == ["PU0013_87074-1_DWP001"]
    assert df["stix_path"].tolist() == [str(run_damlive_dir / INPUT_PROFILE)]
    # not a DamLive result, so no metadata
    assert df[METADATA].isna().all(axis=None)


def test_names_outside_damlive_naming_give_empty_metadata(run_damlive_dir, tmp_path):
    folder = tmp_path / "calc"
    folder.mkdir()
    damlive = next((run_damlive_dir / CALC).rglob("*Stp(1)_Mdl(Bishop)*"))
    shutil.copy(damlive, folder / damlive.name)
    shutil.copy(damlive, folder / "renamed_result.stix")

    df = load(run_damlive_dir, folder).set_index("stix_name")

    assert df.loc["renamed_result", METADATA].isna().all()
    assert df.loc[damlive.stem, "step"] == 1
    # whole numbers and times, also with a missing value
    assert str(df["step"].dtype) == "Int64"
    assert pd.api.types.is_datetime64_dtype(df["timestamp"])


def test_impossible_damlive_time_names_the_file(run_damlive_dir, tmp_path):
    damlive = next((run_damlive_dir / CALC).rglob("*_result.stix"))
    impossible = tmp_path / damlive.name.replace("2024-11-06T07", "2024-13-06T07")
    shutil.copy(damlive, impossible)

    with pytest.raises(ValueError, match="(?s)Onmogelijk tijdstip.*2024-13-06T07"):
        load(run_damlive_dir, impossible)


def test_one_result_is_chosen_with_a_pandas_filter(run_damlive_dir, tmp_path):
    # one location and time with both models, as a mixed DamLive run gives
    bishop = next((run_damlive_dir / CALC).rglob("*Stp(1)_Mdl(Bishop)*"))
    folder = tmp_path / "calc"
    folder.mkdir()
    shutil.copy(bishop, folder / bishop.name)
    shutil.copy(bishop, folder / bishop.name.replace("Mdl(Bishop)", "Mdl(UpliftVan)"))
    df = load(run_damlive_dir, folder)

    same_moment = df[
        (df["location"] == "PU0013_87074-1_DWP001")
        & (df["timestamp"] == pd.Timestamp("2024-11-06T08:00"))
    ]
    assert len(same_moment) == 2
    for model in ["Bishop", "UpliftVan"]:
        chosen = same_moment[same_moment["calculation_model"] == model]
        assert chosen["stix_name"].str.contains(
            f"Mdl({model})", regex=False
        ).tolist() == [True]


def test_paths_are_absolute_with_a_relative_rootdir(run_damlive_dir, monkeypatch):
    """The docs notebooks use a relative `rootdir`."""
    monkeypatch.chdir(run_damlive_dir.parent)

    df = load(Path(run_damlive_dir.name), CALC)

    assert all(Path(p).is_absolute() and Path(p).is_file() for p in df["stix_path"])


def test_missing_path_or_empty_folder_warns(run_damlive_dir, tmp_path):
    with pytest.raises(UserWarning, match="bestaat niet"):
        load(run_damlive_dir, tmp_path / "nowhere")

    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(UserWarning, match="Geen `\\*_result.stix`"):
        load(run_damlive_dir, empty)
