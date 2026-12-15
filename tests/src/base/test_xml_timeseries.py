from xml.etree import ElementTree as ET

import pandas as pd
import pytest

from toolbox_continu_inzicht.base.adapters.input.xml import input_xml_timeseries
from toolbox_continu_inzicht.base.adapters.output.xml import output_xml_timeseries


@pytest.mark.parametrize("input_timezone", [None, "UTC", "+02:00"])
def test_xml_timeseries_round_trip_preserves_moments(tmp_path, input_timezone):
    utc_moments = pd.date_range("2024-11-06 22:00:00", periods=2, freq="h", tz="UTC")
    loads = pd.DataFrame(
        {
            "date_time": utc_moments.tz_convert(input_timezone),
            "measurement_location_code": "PB-288",
            "parameter_code": "H.meting",
            "value": [-2.145, -2.148],
            "unit": "m",
        }
    )
    path = tmp_path / "timeseries.xml"
    config = {"abs_path": path}

    output_xml_timeseries(config, loads)

    assert input_xml_timeseries(config)["date_time"].tolist() == utc_moments.tolist()
    root = ET.parse(path).getroot()
    assert root.findtext("{*}timeZone") == "1.0"
    assert root.find(".//{*}startDate").attrib == {
        "date": "2024-11-06",
        "time": "23:00:00",
    }
    assert root.find(".//{*}endDate").attrib == {
        "date": "2024-11-07",
        "time": "00:00:00",
    }


def test_xml_timeseries_ids_are_the_same_in_every_run(tmp_path):
    """Fixed IDs per code, whatever Python's per-process string hash seed is."""
    loads = pd.DataFrame(
        {
            "date_time": pd.to_datetime(["2024-11-06 22:00:00"] * 2, utc=True),
            "measurement_location_code": ["PB-288", "PB-289"],
            "parameter_code": "H.meting",
            "value": [-2.145, -2.148],
            "unit": "m",
        }
    )
    config = {"abs_path": tmp_path / "timeseries.xml"}
    output_xml_timeseries(config, loads)

    df = input_xml_timeseries(config)

    ids = df.groupby("measurement_location_code")["measurement_location_id"].first()
    assert ids.to_dict() == {"PB-288": 7015217, "PB-289": 652071}
    assert df["parameter_id"].unique().tolist() == [9211616]
