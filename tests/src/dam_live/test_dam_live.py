"""`DamLiveStixToTables(Multiple)` on DamLive result `.stix` files, checked against the test oracle."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pytest
from geolib.geometry.one import Point
from geolib.models.dstability import DStabilityModel
from geolib.models.dstability.analysis import (
    DStabilityBishopAnalysisMethod,
    DStabilityCircle,
    DStabilityUpliftVanAnalysisMethod,
)

from damlive_oracle import expected_soil_color, expected_tables
from toolbox_continu_inzicht.base.config import Config
from toolbox_continu_inzicht.base.data_adapter import DataAdapter
from toolbox_continu_inzicht.dam_live.stix_to_tables import (
    MERGED_CALCULATIONS_COLUMNS,
    DamLiveStixToTables,
    DamLiveStixToTablesMultiple,
)

CALC = "WV2030_Purmer.Calc_tests_sets"
OUTPUTS = [
    "merge_soil",
    "merge_waternet",
    "merge_calculations",
    "damlive_soil",
    "damlive_soil_color",
]
# (location, timestamp) of the DamLive result files in CALC
RESULTS = [
    ("PU0013_87074-1_DWP001", "2024-11-06T07:00:00"),
    ("PU0013_87074-1_DWP001", "2024-11-06T08:00:00"),
    ("PU0021_87074-1_DWP002", "2024-11-06T07:00:00"),
    ("PU0021_87074-1_DWP002", "2024-11-06T08:00:00"),
]


def setup_data_adapter(rootdir: Path) -> DataAdapter:
    data_sets_path = Path(__file__).parent / "data_sets" / "run_damlive"
    config = Config(config_path=data_sets_path / "test_damlive_stix_to_tables.yaml")
    config.lees_config()
    config.global_variables["rootdir"] = rootdir
    return DataAdapter(config)


@contextmanager
def stix_input(
    data_adapter: DataAdapter, stix: pd.DataFrame | Path | str
) -> Iterator[str]:
    """Name of a `.stix` input: a selected row in memory, or a path to read."""
    if isinstance(stix, pd.DataFrame):
        data_adapter.set_dataframe_adapter("stix_selected", stix, if_not_exist="create")
        yield "stix_selected"
    else:
        with data_adapter.temporary_adapter_config(
            "damlive_results", {"path": str(stix)}
        ):
            yield "damlive_results"


def stix_to_tables(
    data_adapter: DataAdapter,
    stix: pd.DataFrame | Path | str,
    output: list[str] = OUTPUTS,
) -> DamLiveStixToTables:
    """Run `DamLiveStixToTables` on `stix`: a selected row, or a path."""
    tables = DamLiveStixToTables(data_adapter=data_adapter)
    with stix_input(data_adapter, stix) as name:
        tables.run(input=[name, "colors"], output=output)
    return tables


def damlive_result(
    data_adapter: DataAdapter, location: str, timestamp: str
) -> pd.DataFrame:
    """The row of the DamLive result in CALC for `location` and `timestamp`."""
    with data_adapter.temporary_adapter_config("damlive_results", {"path": CALC}):
        df = data_adapter.input("damlive_results")
    chosen = df[
        (df["location"] == location) & (df["timestamp"] == pd.Timestamp(timestamp))
    ]
    assert len(chosen) == 1
    return chosen


def stix_path(result: pd.DataFrame) -> Path:
    """Path of a selected result, for the test oracle."""
    return Path(result["stix_path"].iloc[0])


def normalised(df: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Stable sort on `by` and the same null (NaN) everywhere, for comparing tables."""
    df = df.sort_values(by=by, kind="stable").reset_index(drop=True)
    return df.where(df.notna(), np.nan)


@pytest.mark.parametrize(("location", "timestamp"), RESULTS)
def test_tables_match_original_implementation(run_damlive_dir, location, timestamp):
    data_adapter = setup_data_adapter(run_damlive_dir)
    result = damlive_result(data_adapter, location, timestamp)
    tables = stix_to_tables(data_adapter, result)
    expected = expected_tables(stix_path(result))

    pd.testing.assert_frame_equal(
        normalised(tables.df_merged_soils, ["stage_id", "layer_id"]),
        normalised(expected["merged_soil"], ["stage_id", "layer_id"]),
    )
    waternet_order = ["stage_id", "line_type", "line_id", "x"]
    pd.testing.assert_frame_equal(
        normalised(tables.df_merged_waternet, waternet_order),
        normalised(expected["merged_waternet"], waternet_order),
    )
    calculations_order = ["stage_id", "calculationsettings_id", "circle_center_x"]
    pd.testing.assert_frame_equal(
        normalised(tables.df_merged_calculations, calculations_order),
        normalised(expected["merged_calculations"], calculations_order),
    )
    # UpliftVan: one row per circle
    n_circles = 2 if tables.stix.metadata.calculation_model == "UpliftVan" else 1
    assert len(tables.df_merged_calculations) == n_circles


@pytest.mark.parametrize(("location", "timestamp"), RESULTS)
def test_database_tables_match_original_with_corrections(
    run_damlive_dir, location, timestamp
):
    data_adapter = setup_data_adapter(run_damlive_dir)
    result = damlive_result(data_adapter, location, timestamp)
    tables = stix_to_tables(data_adapter, result)
    expected = expected_tables(stix_path(result))

    # datetime is DamLive's calculation moment (UTC+1) in epoch milliseconds
    soil = tables.create_df_damlive_soil()
    moment = datetime.fromisoformat(timestamp).replace(
        tzinfo=timezone(timedelta(hours=1))
    )
    assert (soil["datetime"] == int(moment.timestamp() * 1000)).all()
    assert soil["datetime"].dtype == "int64"
    # the database adapter maps location to measuringstationid, keeps it as
    # damlivelocation and adds parameterid, both IDs from its config
    pd.testing.assert_frame_equal(
        soil.drop(columns=["datetime", "location"]),
        expected["damlive_soil"].drop(columns=["measuringstationid", "parameterid"]),
    )

    # the original put the hex colour in soil_name and stb_name instead of the name
    colors = pd.read_csv(run_damlive_dir / "colors.csv")
    expected_color = expected_soil_color(colors)
    soil_names = colors[colors["type"] == "soil"]["name"].to_list()
    expected_color["soil_name"] = soil_names
    expected_color["stb_name"] = soil_names
    pd.testing.assert_frame_equal(tables.create_df_damlive_soil_color(), expected_color)


def test_soil_table_names_the_damlive_location(run_damlive_dir):
    data_adapter = setup_data_adapter(run_damlive_dir)
    location, timestamp = RESULTS[2]
    stix_to_tables(data_adapter, damlive_result(data_adapter, location, timestamp))

    soil = pd.read_csv(run_damlive_dir / "hidden_damlive_soil.csv", index_col=0)
    assert soil["location"].unique().tolist() == ["PU0021_87074-1_DWP002"]


def set_locations(
    data_adapter: DataAdapter, ids: dict[str, int] | list[tuple[str, int]]
) -> str:
    """A `locations` input: (DamLive location code, station ID) per row."""
    rows = list(ids.items()) if isinstance(ids, dict) else ids
    locations = pd.DataFrame(
        {
            "measurement_location_code": [code for code, _ in rows],
            "measurement_location_id": pd.array([i for _, i in rows], dtype="int64"),
        }
    )
    data_adapter.set_dataframe_adapter("locations", locations, if_not_exist="create")
    return "locations"


def test_locations_input_gives_the_soil_table_its_station_ids(run_damlive_dir):
    data_adapter = setup_data_adapter(run_damlive_dir)
    locations = set_locations(
        data_adapter, {"PU0013_87074-1_DWP001": 37, "PU0021_87074-1_DWP002": 38}
    )
    tables = DamLiveStixToTables(data_adapter=data_adapter)
    with stix_input(data_adapter, damlive_result(data_adapter, *RESULTS[2])) as name:
        tables.run(input=[name, "colors", locations], output=OUTPUTS)

    soil = pd.read_csv(run_damlive_dir / "hidden_damlive_soil.csv", index_col=0)
    assert soil.columns[:2].tolist() == ["location", "measurement_location_id"]
    assert soil["measurement_location_id"].unique().tolist() == [38]


def test_multiple_gives_each_location_its_station_id(run_damlive_dir):
    data_adapter = setup_data_adapter(run_damlive_dir)
    locations = set_locations(
        data_adapter, {"PU0013_87074-1_DWP001": 37, "PU0021_87074-1_DWP002": 38}
    )
    tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
    with stix_input(data_adapter, CALC) as name:
        tables.run(input=[name, "colors", locations], output=OUTPUTS)

    soil = pd.read_csv(run_damlive_dir / "hidden_damlive_soil.csv", index_col=0)
    stations = soil.groupby("location")["measurement_location_id"].unique()
    assert stations.map(list).to_dict() == {
        "PU0013_87074-1_DWP001": [37],
        "PU0021_87074-1_DWP002": [38],
    }
    # the station ID is for Continu Inzicht only; the merged tables stay as they were
    merged = pd.read_csv(run_damlive_dir / "hidden_merged_soil.csv", index_col=0)
    assert "measurement_location_id" not in merged


@pytest.fixture
def damlive_soil_database_adapter(run_damlive_dir, monkeypatch):
    data_adapter = setup_data_adapter(run_damlive_dir)
    dotenv_path = run_damlive_dir / ".env.test"
    credentials = {
        "postgresql_host": "localhost",
        "postgresql_port": "5432",
        "postgresql_user": "test",
        "postgresql_password": "test",
    }
    for key, value in credentials.items():
        monkeypatch.setenv(key, value)
    dotenv_path.write_text(
        "".join(f"{key}={value}\n" for key, value in credentials.items()),
        encoding="utf-8",
    )
    data_adapter.config.global_variables["dotenv_path"] = dotenv_path
    data_adapter.config.data_adapters["damlive_soil"].update(
        {
            "type": "ci_postgresql_damlive_soil",
            "database": "continuinzicht",
            "schema": "test",
            "parameter_id": 205,
        }
    )
    set_locations(
        data_adapter, {"PU0013_87074-1_DWP001": 37, "PU0021_87074-1_DWP002": 38}
    )
    return data_adapter


def write_soil_to_database(data_adapter: DataAdapter, tables, stix) -> list:
    """Run `tables` on `stix` and the `locations` input with the database outputs;
    the rows passed to each `to_sql`."""
    with (
        stix_input(data_adapter, stix) as name,
        patch("sqlalchemy.create_engine"),
        patch.object(pd.DataFrame, "to_sql", autospec=True) as to_sql,
    ):
        tables.run(input=[name, "colors", "locations"], output=OUTPUTS)
    assert to_sql.call_args_list[0].kwargs["name"] == "data_damlive_soil"
    return [call.args[0] for call in to_sql.call_args_list]


def test_damlive_soil_database_output_maps_the_location_to_its_station(
    damlive_soil_database_adapter,
):
    data_adapter = damlive_soil_database_adapter
    result = damlive_result(data_adapter, *RESULTS[2])
    tables = DamLiveStixToTables(data_adapter=data_adapter)

    rows = write_soil_to_database(data_adapter, tables, result)[0]

    assert "location" not in rows
    assert "measurement_location_id" not in rows
    assert rows["measuringstationid"].unique().tolist() == [38]
    assert rows["parameterid"].unique().tolist() == [205]
    assert rows["datetime"].nunique() == 1


@pytest.mark.parametrize("multiple", [False, True])
def test_location_missing_from_locations_writes_no_output(run_damlive_dir, multiple):
    data_adapter = setup_data_adapter(run_damlive_dir)
    locations = set_locations(data_adapter, {"PU0013_87074-1_DWP001": 37})
    if multiple:
        tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
        stix = CALC
    else:
        tables = DamLiveStixToTables(data_adapter=data_adapter)
        stix = damlive_result(data_adapter, *RESULTS[2])

    with stix_input(data_adapter, stix) as name:
        with pytest.raises(KeyError, match="locations.*PU0021_87074-1_DWP002"):
            tables.run(input=[name, "colors", locations], output=OUTPUTS)
    assert not list(run_damlive_dir.glob("hidden_*.csv"))


@pytest.mark.parametrize("multiple", [False, True])
def test_code_with_two_station_ids_writes_no_output(run_damlive_dir, multiple):
    data_adapter = setup_data_adapter(run_damlive_dir)
    locations = set_locations(
        data_adapter,
        [
            ("PU0013_87074-1_DWP001", 37),
            ("PU0021_87074-1_DWP002", 38),
            ("PU0021_87074-1_DWP002", 39),
        ],
    )
    if multiple:
        tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
        stix = CALC
    else:
        tables = DamLiveStixToTables(data_adapter=data_adapter)
        stix = damlive_result(data_adapter, *RESULTS[0])

    with stix_input(data_adapter, stix) as name:
        with pytest.raises(ValueError, match="locations.*PU0021_87074-1_DWP002"):
            tables.run(input=[name, "colors", locations], output=OUTPUTS)
    assert not list(run_damlive_dir.glob("hidden_*.csv"))


def test_code_repeated_with_the_same_station_id_is_accepted(run_damlive_dir):
    data_adapter = setup_data_adapter(run_damlive_dir)
    locations = set_locations(
        data_adapter,
        [("PU0021_87074-1_DWP002", 38), ("PU0021_87074-1_DWP002", 38)],
    )
    tables = DamLiveStixToTables(data_adapter=data_adapter)
    with stix_input(data_adapter, damlive_result(data_adapter, *RESULTS[2])) as name:
        tables.run(input=[name, "colors", locations], output=OUTPUTS)

    soil = pd.read_csv(run_damlive_dir / "hidden_damlive_soil.csv", index_col=0)
    assert soil["measurement_location_id"].unique().tolist() == [38]


@pytest.mark.parametrize(
    "tables_class", [DamLiveStixToTables, DamLiveStixToTablesMultiple]
)
@pytest.mark.parametrize("extra", [[], ["colors", "locations", "colors"]])
def test_run_takes_stix_colors_and_optional_locations(
    run_damlive_dir, tables_class, extra
):
    data_adapter = setup_data_adapter(run_damlive_dir)
    inputs = ["damlive_results"] + extra
    with pytest.raises(ValueError, match="stix, colors.*locations"):
        tables_class(data_adapter=data_adapter).run(input=inputs, output=OUTPUTS)


def test_multiple_writes_each_location_under_its_own_station(
    run_damlive_dir, damlive_soil_database_adapter
):
    data_adapter = damlive_soil_database_adapter
    tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)

    # PU0013 under Bishop, PU0021 under UpliftVan
    rows = write_soil_to_database(data_adapter, tables, CALC)[0]

    # two locations, two time steps each: every combination keeps its own rows
    stations = rows.groupby("measuringstationid")["datetime"].nunique()
    assert stations.to_dict() == {37: 2, 38: 2}
    assert rows["parameterid"].unique().tolist() == [205]


def test_profiles_on_one_station_stay_apart_by_damlive_location(
    damlive_soil_database_adapter,
):
    """Several DamLive profiles can share one measurement location ID."""
    data_adapter = damlive_soil_database_adapter
    set_locations(
        data_adapter, {"PU0013_87074-1_DWP001": 37, "PU0021_87074-1_DWP002": 37}
    )
    tables = DamLiveStixToTablesMultiple(data_adapter=data_adapter)

    rows = write_soil_to_database(data_adapter, tables, CALC)[0]

    assert rows["measuringstationid"].unique().tolist() == [37]
    profiles = rows.groupby("damlivelocation")["datetime"].nunique()
    assert profiles.to_dict() == {
        "PU0013_87074-1_DWP001": 2,
        "PU0021_87074-1_DWP002": 2,
    }


@pytest.mark.parametrize(
    ("options", "error", "match"),
    [
        ({"parameter_id": None}, KeyError, "parameter_id"),
        ({"parameter_id": 205.5}, ValueError, "parameter_id"),
    ],
)
def test_damlive_soil_database_output_requires_a_parameter_id(
    damlive_soil_database_adapter, options, error, match
):
    data_adapter = damlive_soil_database_adapter
    config = data_adapter.config.data_adapters["damlive_soil"]
    for setting, value in options.items():
        if value is None:
            del config[setting]
        else:
            config[setting] = value
    soil = pd.DataFrame(
        {
            "location": ["PU0013_87074-1_DWP001"],
            "measurement_location_id": [37],
            "itemid": [1],
        }
    )

    with patch("sqlalchemy.create_engine") as create_engine:
        with pytest.raises(error, match=match):
            data_adapter.output("damlive_soil", soil)
    create_engine.assert_not_called()


@pytest.mark.parametrize("missing", [None, np.nan])
def test_damlive_soil_database_output_requires_a_damlive_location(
    damlive_soil_database_adapter, missing
):
    # a .stix without a location in the stix input, such as a name outside DamLive's
    # naming; read back from a csv, the missing location is NaN
    soil = pd.DataFrame(
        {"location": [missing], "measurement_location_id": [37], "itemid": [1]}
    )

    with patch("sqlalchemy.create_engine") as create_engine:
        with pytest.raises(ValueError, match="stix-input heeft geen `location`"):
            damlive_soil_database_adapter.output("damlive_soil", soil)
    create_engine.assert_not_called()


def test_damlive_soil_database_output_puts_configured_ids_first(
    damlive_soil_database_adapter,
):
    data_adapter = damlive_soil_database_adapter
    # an incoming parameterid is replaced by the configured one
    soil = pd.DataFrame(
        {
            "location": ["PU0013_87074-1_DWP001"],
            "measurement_location_id": [37],
            "parameterid": [1],
            "itemid": [1],
        }
    )

    with (
        patch("sqlalchemy.create_engine"),
        patch.object(pd.DataFrame, "to_sql", autospec=True) as to_sql,
    ):
        data_adapter.output("damlive_soil", soil)

    rows = to_sql.call_args.args[0]
    assert rows.to_dict("list") == {
        "measuringstationid": [37],
        "damlivelocation": ["PU0013_87074-1_DWP001"],
        "parameterid": [205],
        "itemid": [1],
    }


def test_damlive_soil_database_output_needs_station_ids_from_locations(
    damlive_soil_database_adapter,
):
    # a soil table from a run without the `locations` input
    soil = pd.DataFrame({"location": ["PU0013_87074-1_DWP001"], "itemid": [1]})

    with patch("sqlalchemy.create_engine") as create_engine:
        with pytest.raises(KeyError, match="measurement_location_id.*locations"):
            damlive_soil_database_adapter.output("damlive_soil", soil)
    create_engine.assert_not_called()


def test_database_tables_need_a_damlive_timestamp(run_damlive_dir):
    """Soil rows can only be linked to DamLive's output on location and time."""
    # the stix input gives the location but not the time
    data_adapter = setup_data_adapter(run_damlive_dir)
    result = damlive_result(data_adapter, *RESULTS[0])
    result = result.assign(stix_name="object-1", timestamp=pd.NaT)

    with pytest.raises(ValueError, match="(?s)object-1.*timestamp"):
        stix_to_tables(data_adapter, result)
    assert not list(run_damlive_dir.glob("hidden_*.csv"))


def test_folder_with_several_files_points_to_multiple(run_damlive_dir):
    data_adapter = setup_data_adapter(run_damlive_dir)

    with pytest.raises(UserWarning, match="4 stix-bestanden.*Multiple"):
        stix_to_tables(data_adapter, CALC)


@pytest.mark.parametrize(("location", "timestamp"), [RESULTS[0], RESULTS[-1]])
def test_plot_stage_draws_soils_waterlines_and_slip_surface(
    run_damlive_dir, location, timestamp
):
    data_adapter = setup_data_adapter(run_damlive_dir)
    tables = stix_to_tables(
        data_adapter, damlive_result(data_adapter, location, timestamp)
    )
    stage_id = tables.df_merged_soils["stage_id"].iloc[0]

    fig, ax = tables.plot_stage(stage_id=stage_id, xlim=(0, 65), ylim=(-15, 6))

    assert ax.get_xlim() == (0, 65)
    assert ax.get_ylim() == (-15, 6)
    assert len(ax.patches) == len(tables.df_merged_soils)
    slip_lines = [line for line in ax.lines if line.get_color() == "red"]
    # Bishop: one arc; UpliftVan: two arcs and the tangent between them
    upliftvan = tables.stix.metadata.calculation_model == "UpliftVan"
    assert len(slip_lines) == (3 if upliftvan else 1)
    plt.close(fig)


# Soil codes from GEOLib's default soil collection
CLAY = "H_Aa_ht_new"
SAND = "H_Rk_k_shallow"


def add_layers(model: DStabilityModel, top_soil: str, bottom_soil: str, head: float):
    """Two layers and a phreatic line at `head` in the model's current stage."""
    model.add_layer(
        [Point(x=0, z=0), Point(x=50, z=0), Point(x=50, z=-5), Point(x=0, z=-5)],
        top_soil,
        label="top",
    )
    model.add_layer(
        [Point(x=0, z=-5), Point(x=50, z=-5), Point(x=50, z=-10), Point(x=0, z=-10)],
        bottom_soil,
        label="bottom",
    )
    model.add_head_line(
        [Point(x=0, z=head), Point(x=50, z=head)], label="PL1", is_phreatic_line=True
    )


def test_several_stages_and_calculations(run_damlive_dir, tmp_path):
    """A model with two stages and two calculations gives one row per layer per stage.

    The model has two stages with swapped soils (clay on sand, then sand on clay) and
    a different phreatic level, plus a Bishop and an UpliftVan calculation. Expected:
    4 soil rows (2 stages x 2 layers, not multiplied by the 2 calculations), each
    layer with the soil of its own stage, each stage with its own phreatic line, and
    per stage 3 calculation rows (1 Bishop circle and 2 UpliftVan circles) linked to
    the right calculation settings.
    """
    model = DStabilityModel()
    add_layers(model, CLAY, SAND, head=-1)
    model.add_stage(label="Stage 2")
    add_layers(model, SAND, CLAY, head=-2)

    # Two calculations in the scenario: Bishop (one circle) and UpliftVan (two)
    model.set_model(
        DStabilityBishopAnalysisMethod(
            circle=DStabilityCircle(center=Point(x=25, z=5), radius=10)
        )
    )
    model.add_calculation(label="UpliftVan")
    model.set_model(
        DStabilityUpliftVanAnalysisMethod(
            first_circle=DStabilityCircle(center=Point(x=20, z=5), radius=10),
            second_circle_center=Point(x=30, z=5),
        )
    )
    stix = tmp_path / "two_stages.stix"
    model.serialize(stix)

    data_adapter = setup_data_adapter(run_damlive_dir)
    tables = stix_to_tables(data_adapter, stix, OUTPUTS[:3])

    # one set of soil polygons per stage, each layer with the soil of its own stage
    soils = tables.df_merged_soils
    soil_per_layer = {}
    for _, row in soils.iterrows():
        soil_per_layer[(row["stage_label"], row["layer_label"])] = row["code"]
    assert len(soils) == 4
    assert soil_per_layer == {
        ("Stage 1", "top"): CLAY,
        ("Stage 1", "bottom"): SAND,
        ("Stage 2", "top"): SAND,
        ("Stage 2", "bottom"): CLAY,
    }

    # each stage has its own waternet
    waternet = tables.df_merged_waternet
    head_per_stage = {}
    for stage_label, df_stage in waternet.groupby("stage_label"):
        head_per_stage[stage_label] = sorted(set(df_stage["z"]))
    assert head_per_stage == {"Stage 1": [-1.0], "Stage 2": [-2.0]}

    # per stage every calculation of the scenario, one row per circle
    settings_id = {}
    for calculation in tables.stix.scenarios[0].Calculations:
        settings = tables.stix.settings_of(calculation)
        settings_id[settings.AnalysisType.value] = settings.Id
    expected_rows = [
        (settings_id["Bishop"], "Bishop"),
        (settings_id["UpliftVan"], "UpliftVan"),
        (settings_id["UpliftVan"], "UpliftVan"),
    ]
    calculations = tables.df_merged_calculations
    assert calculations["stage_id"].nunique() == 2
    for _, df_stage in calculations.groupby("stage_id"):
        rows = zip(df_stage["calculationsettings_id"], df_stage["analysis_type"])
        assert sorted(rows) == sorted(expected_rows)


def test_model_without_calculations(run_damlive_dir, tmp_path):
    """A model without calculations still gives the soil and waternet tables.

    The model has one stage with two layers and a phreatic line of two points, and
    its only calculation is removed. Expected: 2 soil rows, 2 waternet rows, and an
    empty calculations table that still has its columns.
    """
    model = DStabilityModel()
    add_layers(model, CLAY, SAND, head=-1)
    model.scenarios[0].Calculations = []
    stix = tmp_path / "no_calculations.stix"
    model.serialize(stix)

    data_adapter = setup_data_adapter(run_damlive_dir)
    tables = stix_to_tables(data_adapter, stix, OUTPUTS[:3])

    assert len(tables.df_merged_soils) == 2
    assert len(tables.df_merged_waternet) == 2
    calculations = tables.df_merged_calculations
    assert calculations.empty
    assert list(calculations.columns) == MERGED_CALCULATIONS_COLUMNS


IDENTIFYING_COLUMNS = [
    "stix_name",
    "location",
    "timestamp",
    "step",
    "calculation_model",
]


def test_multiple_concatenates_every_file_with_identifying_columns(run_damlive_dir):
    """The whole Calc folder in one run: each file's rows equal the single module's.

    The test Calc folder holds 4 results (Bishop and UpliftVan, two time steps each).
    Every row starts with the columns that name its file, and each file's slice
    equals what `DamLiveStixToTables` gives for that file alone.
    """
    data_adapter = setup_data_adapter(run_damlive_dir)
    multiple = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
    with data_adapter.temporary_adapter_config("damlive_results", {"path": CALC}):
        multiple.run(input=["damlive_results", "colors"], output=OUTPUTS)
        df_stix = data_adapter.input("damlive_results")
    # read the database tables now: the single runs below write the same outputs
    df_damlive_soil = pd.read_csv(
        run_damlive_dir / "hidden_damlive_soil.csv", index_col=0
    )
    df_soil_color = pd.read_csv(
        run_damlive_dir / "hidden_damlive_soil_color.csv", index_col=0
    )

    tables = {
        "df_merged_soils": multiple.df_merged_soils,
        "df_merged_waternet": multiple.df_merged_waternet,
        "df_merged_calculations": multiple.df_merged_calculations,
    }
    for df in tables.values():
        assert list(df.columns[:5]) == IDENTIFYING_COLUMNS
        assert set(df["stix_name"]) == set(df_stix["stix_name"])

    soil_rows = 0
    damlive_soil_rows = 0
    for name in df_stix["stix_name"]:
        single = stix_to_tables(data_adapter, df_stix[df_stix["stix_name"] == name])
        stix = single.stix
        soil_rows += len(single.df_merged_soils)
        damlive_soil_rows += len(single.create_df_damlive_soil())
        for attribute, df in tables.items():
            df_file = df[df["stix_name"] == name]
            assert (df_file["location"] == stix.metadata.location).all()
            assert (df_file["timestamp"] == stix.metadata.timestamp).all()
            assert (df_file["step"] == stix.metadata.step).all()
            assert (
                df_file["calculation_model"] == stix.metadata.calculation_model
            ).all()
            pd.testing.assert_frame_equal(
                df_file.drop(columns=IDENTIFYING_COLUMNS).reset_index(drop=True),
                getattr(single, attribute).reset_index(drop=True),
                check_dtype=False,
            )
    assert len(multiple.df_merged_soils) == soil_rows

    # database tables: soil concatenated without extra columns, colours once
    assert list(df_damlive_soil.columns) == list(
        single.create_df_damlive_soil().columns
    )
    assert len(df_damlive_soil) == damlive_soil_rows
    assert df_damlive_soil["datetime"].nunique() == 2  # two time steps
    assert len(df_soil_color) == len(single.create_df_damlive_soil_color())


def test_multiple_keeps_same_named_results_from_both_model_folders(run_damlive_dir):
    stability = run_damlive_dir / CALC / "Stability"
    bishop, bishop_later = sorted((stability / "Bishop").glob("*_result.stix"))
    uplift_van, uplift_van_later = sorted(
        (stability / "UpliftVan").glob("*_result.stix")
    )
    shared_name = bishop.name.replace("_Mdl(Bishop)_", "_Mdl(BishopUpliftVan)_")
    bishop.rename(bishop.with_name(shared_name))
    uplift_van.rename(uplift_van.with_name(shared_name))

    data_adapter = setup_data_adapter(run_damlive_dir)
    multiple = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
    with data_adapter.temporary_adapter_config("damlive_results", {"path": CALC}):
        multiple.run(input=["damlive_results", "colors"], output=OUTPUTS[:3])

    shared_stem = Path(shared_name).stem
    calculations = multiple.df_merged_calculations
    sources = calculations[["stix_name", "calculation_model", "analysis_type"]]
    assert set(sources.itertuples(index=False, name=None)) == {
        (f"Stability/Bishop/{shared_stem}", "BishopUpliftVan", "Bishop"),
        (f"Stability/UpliftVan/{shared_stem}", "BishopUpliftVan", "UpliftVan"),
        (f"Stability/Bishop/{bishop_later.stem}", "Bishop", "Bishop"),
        (f"Stability/UpliftVan/{uplift_van_later.stem}", "UpliftVan", "UpliftVan"),
    }

    # data_damlive_soil tells files apart only by DamLive location and time. The two
    # shared-name files have the same location and time, but a different geometry.
    with (
        data_adapter.temporary_adapter_config("damlive_results", {"path": CALC}),
        pytest.raises(ValueError) as error,
    ):
        multiple.run(input=["damlive_results", "colors"], output=OUTPUTS)
    assert f"Stability/Bishop/{shared_stem}" in str(error.value)
    assert f"Stability/UpliftVan/{shared_stem}" in str(error.value)

    # With the same geometry, as both models of one DamLive run share, the soil
    # rows of that location and time are written once.
    (stability / "UpliftVan" / shared_name).write_bytes(
        (stability / "Bishop" / shared_name).read_bytes()
    )
    with data_adapter.temporary_adapter_config("damlive_results", {"path": CALC}):
        multiple.run(input=["damlive_results", "colors"], output=OUTPUTS)
    soil = pd.read_csv(run_damlive_dir / "hidden_damlive_soil.csv", index_col=0)

    rows_per_moment = {}
    for stix in [stability / "Bishop" / shared_name, bishop_later, uplift_van_later]:
        single = stix_to_tables(data_adapter, stix).create_df_damlive_soil()
        moment = (single["location"].iloc[0], single["datetime"].iloc[0])
        rows_per_moment[moment] = len(single)
    assert soil.groupby(["location", "datetime"]).size().to_dict() == rows_per_moment


def test_multiple_on_one_file_equals_single_plus_identifying_columns(run_damlive_dir):
    data_adapter = setup_data_adapter(run_damlive_dir)
    path = stix_path(
        damlive_result(data_adapter, "PU0013_87074-1_DWP001", "2024-11-06T08:00:00")
    )

    multiple = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
    with data_adapter.temporary_adapter_config("damlive_results", {"path": str(path)}):
        multiple.run(input=["damlive_results", "colors"], output=OUTPUTS[:3])
    single = stix_to_tables(data_adapter, path)

    assert (multiple.df_merged_soils["stix_name"] == path.stem).all()
    pd.testing.assert_frame_equal(
        multiple.df_merged_soils.drop(columns=IDENTIFYING_COLUMNS),
        single.df_merged_soils,
        check_dtype=False,
    )
