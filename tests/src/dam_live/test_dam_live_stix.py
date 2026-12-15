"""Reading `.stix` files in the DamLive step: `DamLiveStixToTables(Multiple).run` on
the `damlive_stix` input."""

import json
import shutil
import warnings
import zipfile
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from toolbox_continu_inzicht.base.adapters.input.dam_live.stix import DamLiveMetadata
from toolbox_continu_inzicht.base.config import Config
from toolbox_continu_inzicht.base.data_adapter import DataAdapter
from toolbox_continu_inzicht.dam_live import (
    DamLiveStixToTables,
    DamLiveStixToTablesMultiple,
)

CALC = Path("WV2030_Purmer.Calc_tests_sets")
INPUT_PROFILE = Path("WV2030_Purmer.geometries2D") / "PU0013_87074-1_DWP001.stix"
OUTPUTS = ["merge_soil", "merge_waternet", "merge_calculations"]


def setup_data_adapter(rootdir: Path) -> DataAdapter:
    config = Config(
        config_path=Path(__file__).parent
        / "data_sets"
        / "run_damlive"
        / "test_damlive_stix_to_tables.yaml"
    )
    config.lees_config()
    config.global_variables["rootdir"] = rootdir
    return DataAdapter(config)


def a_damlive_result(rootdir: Path) -> Path:
    """The first DamLive result `.stix` in CALC."""
    return next((rootdir / CALC).rglob("*_result.stix"))


def run_multiple(data_adapter: DataAdapter, path: Path | str):
    """Run `DamLiveStixToTablesMultiple` with the `.stix` input pointed at `path`."""
    tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
    with data_adapter.temporary_adapter_config("damlive_results", {"path": str(path)}):
        tables.run(input=["damlive_results", "colors"], output=OUTPUTS)
    return tables


def test_multiple_reads_every_damlive_result_with_its_metadata(run_damlive_dir):
    tables = run_multiple(setup_data_adapter(run_damlive_dir), CALC)

    metadata = ["location", "step", "calculation_model", "timestamp"]
    per_file = tables.df_merged_soils.groupby("stix_name")[metadata].first()
    assert sorted(per_file.itertuples(index=False, name=None)) == [
        ("PU0013_87074-1_DWP001", 0, "Bishop", pd.Timestamp(datetime(2024, 11, 6, 7))),
        ("PU0013_87074-1_DWP001", 1, "Bishop", pd.Timestamp(datetime(2024, 11, 6, 8))),
        (
            "PU0021_87074-1_DWP002",
            0,
            "UpliftVan",
            pd.Timestamp(datetime(2024, 11, 6, 7)),
        ),
        (
            "PU0021_87074-1_DWP002",
            1,
            "UpliftVan",
            pd.Timestamp(datetime(2024, 11, 6, 8)),
        ),
    ]


def test_multiple_warns_for_names_outside_damlive_naming(run_damlive_dir, tmp_path):
    folder = tmp_path / "calc"
    folder.mkdir()
    damlive = a_damlive_result(run_damlive_dir)
    shutil.copy(damlive, folder / damlive.name)
    shutil.copy(damlive, folder / "renamed_result.stix")

    with pytest.warns(UserWarning, match="renamed_result") as record:
        tables = run_multiple(setup_data_adapter(run_damlive_dir), folder)

    messages = [str(w.message) for w in record if "stix-input" in str(w.message)]
    assert messages == ["renamed_result: geen location en timestamp in de stix-input"]
    locations = tables.df_merged_soils.groupby("stix_name")["location"].first()
    assert locations.isna().to_dict() == {damlive.stem: False, "renamed_result": True}


def test_single_input_profile_reads_without_damlive_metadata_or_warning(
    run_damlive_dir,
):
    data_adapter = setup_data_adapter(run_damlive_dir)
    tables = DamLiveStixToTables(data_adapter=data_adapter)

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        with data_adapter.temporary_adapter_config(
            "damlive_results", {"path": str(INPUT_PROFILE)}
        ):
            tables.run(input=["damlive_results", "colors"], output=OUTPUTS)

    stix = tables.stix
    assert stix.name == "PU0013_87074-1_DWP001"
    assert stix.metadata == DamLiveMetadata()
    assert not tables.df_merged_soils.empty


def read_calc(data_adapter: DataAdapter) -> pd.DataFrame:
    with data_adapter.temporary_adapter_config("damlive_results", {"path": str(CALC)}):
        return data_adapter.input("damlive_results")


def test_metadata_comes_from_the_columns(run_damlive_dir):
    """The metadata columns win over the file name."""
    data_adapter = setup_data_adapter(run_damlive_dir)
    row = read_calc(data_adapter).iloc[[0]]
    assert row["location"].tolist() == ["PU0013_87074-1_DWP001"]
    row = row.assign(
        location="column_location",
        step=7,
        calculation_model="UpliftVan",
        timestamp=pd.Timestamp("2025-01-02T03:00"),
    )
    data_adapter.set_dataframe_adapter("stix_selected", row, if_not_exist="create")

    tables = DamLiveStixToTables(data_adapter=data_adapter)
    tables.run(input=["stix_selected", "colors"], output=OUTPUTS)

    stix = tables.stix
    assert stix.metadata == DamLiveMetadata(
        location="column_location",
        timestamp=datetime(2025, 1, 2, 3),
        step=7,
        calculation_model="UpliftVan",
    )


def run_single(data_adapter: DataAdapter, path: Path | str) -> DamLiveStixToTables:
    """Run `DamLiveStixToTables` with the `.stix` input pointed at `path`."""
    tables = DamLiveStixToTables(data_adapter=data_adapter)
    with data_adapter.temporary_adapter_config("damlive_results", {"path": str(path)}):
        tables.run(input=["damlive_results", "colors"], output=OUTPUTS)
    return tables


def test_unreadable_stix_names_the_file(run_damlive_dir, tmp_path):
    not_a_zip = tmp_path / "not_a_zip_result.stix"
    not_a_zip.write_text("not a zip")

    with pytest.raises(ValueError, match="not_a_zip_result"):
        run_single(setup_data_adapter(run_damlive_dir), not_a_zip)


def test_settings_without_analysis_type_names_the_file(run_damlive_dir, tmp_path):
    damlive = a_damlive_result(run_damlive_dir)
    no_analysis_type = tmp_path / "no_analysis_type_result.stix"
    with (
        zipfile.ZipFile(damlive) as source,
        zipfile.ZipFile(no_analysis_type, "w") as target,
    ):
        for name in source.namelist():
            data = source.read(name)
            if name.startswith("calculationsettings/"):
                settings = json.loads(data)
                settings["AnalysisType"] = None
                data = json.dumps(settings)
            target.writestr(name, data)

    with pytest.raises(ValueError, match="(?s)no_analysis_type_result.*AnalysisType"):
        run_single(setup_data_adapter(run_damlive_dir), no_analysis_type)


def run_in_memory(data_adapter: DataAdapter, df: pd.DataFrame, tables_class):
    """Run `tables_class` on `df`, given through the `python` input type."""
    data_adapter.set_dataframe_adapter("stix_in_memory", df, if_not_exist="create")
    tables = tables_class(data_adapter=data_adapter)
    tables.run(input=["stix_in_memory", "colors"], output=OUTPUTS)
    return tables


def test_name_and_content_alone_give_the_same_tables_as_disk(run_damlive_dir):
    """Only a name and the bytes; the metadata is then empty."""
    damlive = a_damlive_result(run_damlive_dir)
    from_disk = run_single(setup_data_adapter(run_damlive_dir), damlive)
    df = pd.DataFrame({"stix_name": [damlive.stem], "content": [damlive.read_bytes()]})

    in_memory = run_in_memory(
        setup_data_adapter(run_damlive_dir), df, DamLiveStixToTables
    )

    stix = in_memory.stix
    assert stix.name == damlive.stem
    assert stix.metadata == DamLiveMetadata()
    for table in ["df_merged_soils", "df_merged_waternet", "df_merged_calculations"]:
        pd.testing.assert_frame_equal(
            getattr(in_memory, table), getattr(from_disk, table)
        )


def test_metadata_columns_end_up_in_the_tables(run_damlive_dir):
    """Only some metadata columns may be given; the rest stays empty."""
    damlive = a_damlive_result(run_damlive_dir)
    df = pd.DataFrame(
        {
            "stix_name": ["object-1"],
            "content": [damlive.read_bytes()],
            "location": ["column_location"],
            "timestamp": [pd.Timestamp("2025-01-02T03:00")],
        }
    )

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        tables = run_in_memory(
            setup_data_adapter(run_damlive_dir), df, DamLiveStixToTablesMultiple
        )

    metadata = ["stix_name", "location", "step", "calculation_model", "timestamp"]
    per_file = tables.df_merged_soils[metadata].drop_duplicates()
    assert len(per_file) == 1
    row = per_file.iloc[0]
    assert (row["stix_name"], row["location"], row["timestamp"]) == (
        "object-1",
        "column_location",
        pd.Timestamp(datetime(2025, 1, 2, 3)),
    )
    assert pd.isna(row["step"]) and pd.isna(row["calculation_model"])


@pytest.mark.parametrize("buffer_type", [memoryview, bytearray])
def test_bytearray_and_memoryview_content_are_accepted(run_damlive_dir, buffer_type):
    damlive = a_damlive_result(run_damlive_dir)
    df = pd.DataFrame(
        {"stix_name": [damlive.stem], "content": [buffer_type(damlive.read_bytes())]}
    )

    tables = run_in_memory(setup_data_adapter(run_damlive_dir), df, DamLiveStixToTables)

    assert tables.stix.name == damlive.stem
    assert not tables.df_merged_soils.empty


def test_content_that_is_not_bytes_names_the_file(run_damlive_dir):
    """Such as text, or None."""
    df = pd.DataFrame({"stix_name": ["object-1"], "content": ["not bytes"]})

    with pytest.raises(ValueError, match="(?s)object-1.*str"):
        run_in_memory(setup_data_adapter(run_damlive_dir), df, DamLiveStixToTables)


def test_errors_name_the_stix_path_when_there_is_one(run_damlive_dir):
    """The path, if any, is where the user can find the file."""
    df = pd.DataFrame(
        {
            "stix_name": ["object-1"],
            "stix_path": ["runs/object-1.stix"],
            "content": [b"not a zip"],
        }
    )

    with pytest.raises(ValueError, match="runs/object-1.stix"):
        run_in_memory(setup_data_adapter(run_damlive_dir), df, DamLiveStixToTables)


def test_input_without_name_or_content_is_refused_by_the_schema(run_damlive_dir):
    """The input schema names the columns it expects."""
    df = pd.DataFrame({"name": ["object-1"], "blob": [b"..."]})

    with pytest.raises(UserWarning, match=r"(?s)Kolommen.*stix_name.*content"):
        run_in_memory(setup_data_adapter(run_damlive_dir), df, DamLiveStixToTables)


def test_duplicate_names_are_refused_not_dropped(run_damlive_dir):
    """Only the duplicated names are named."""
    content = a_damlive_result(run_damlive_dir).read_bytes()
    df = pd.DataFrame(
        {"stix_name": ["object-1", "object-2", "object-1"], "content": [content] * 3}
    )

    with pytest.raises(ValueError, match="object-1") as error:
        run_in_memory(
            setup_data_adapter(run_damlive_dir), df, DamLiveStixToTablesMultiple
        )
    assert "object-2" not in str(error.value)


@pytest.mark.parametrize(("column", "value"), [("step", 7.5), ("timestamp", "noon")])
def test_metadata_of_the_wrong_type_names_the_file(run_damlive_dir, column, value):
    """The metadata is validated into its types; an error names the file."""
    content = a_damlive_result(run_damlive_dir).read_bytes()
    df = pd.DataFrame(
        {"stix_name": ["object-1"], "content": [content], column: [value]}
    )

    with pytest.raises(ValueError, match=f"(?s)object-1.*{column}"):
        run_in_memory(setup_data_adapter(run_damlive_dir), df, DamLiveStixToTables)


@pytest.mark.parametrize("empty", [None, "", "  "])
def test_rows_without_a_name_are_refused(run_damlive_dir, empty):
    """Without a name a file can't be told apart or found back."""
    content = a_damlive_result(run_damlive_dir).read_bytes()
    df = pd.DataFrame({"stix_name": ["object-1", empty], "content": [content] * 2})

    with pytest.raises(ValueError, match="stix_name"):
        run_in_memory(
            setup_data_adapter(run_damlive_dir), df, DamLiveStixToTablesMultiple
        )


DATABASE_OUTPUTS = [*OUTPUTS, "damlive_soil", "damlive_soil_color"]


def test_multiple_database_tables_stop_at_a_file_without_metadata(run_damlive_dir):
    """Soil rows need location and time; nothing is written, and nothing warns."""
    content = a_damlive_result(run_damlive_dir).read_bytes()
    df = pd.DataFrame(
        {
            "stix_name": ["complete", "no_timestamp", "nothing"],
            "content": [content] * 3,
            "location": ["PU0013_87074-1_DWP001", "PU0013_87074-1_DWP001", None],
            "timestamp": [pd.Timestamp("2025-01-02T03:00"), pd.NaT, pd.NaT],
        }
    )
    data_adapter = setup_data_adapter(run_damlive_dir)
    data_adapter.set_dataframe_adapter("stix_in_memory", df, if_not_exist="create")
    tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)

    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        with pytest.raises(ValueError, match="(?s)no_timestamp.*timestamp"):
            tables.run(input=["stix_in_memory", "colors"], output=DATABASE_OUTPUTS)

    assert not list(run_damlive_dir.glob("hidden_*.csv"))
