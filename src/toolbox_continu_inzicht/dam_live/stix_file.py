"""Reading D-Stability `.stix` files, including DamLive's reduced result files.

The `damlive_stix` input type gives the files as bytes; this module reads them. A
`.stix` is a zip of JSON files. Each JSON is validated into GEOLib's typed classes.
GEOLib's `DStabilityModel` is not used: it rejects the reduced `.stix` files DamLive
writes (missing files such as `soilcorrelations.json`, `null` sub-objects in
`soils.json` and `null` stage references such as `DecorationsId`).
"""

import io
import json
import zipfile
from collections.abc import Iterator

from pydantic import BaseModel, Field, ValidationError

from toolbox_continu_inzicht.base.adapters.input.dam_live.stix import DamLiveMetadata

# Imported at import time: pydantic needs GEOLib's types when it builds StixFile
# below. dam_live/__init__.py imports this module only when it is used.
try:
    from geolib.models.dstability import internal
except ModuleNotFoundError as e:
    if e.name != "geolib":
        raise
    raise ImportError(
        "d-geolib is not installed, install toolbox-continu-inzicht[dam_live]"
    ) from e


class StixFile(BaseModel):
    """Read-only, typed view of one `.stix` file.

    Holds the parts of the model the toolbox uses, as GEOLib objects. It can't write,
    calculate or read calculation results; DamLive's result `.stix` files hold no
    results anyway (DamLive's numbers are in its FEWS output time series).

    `name` is the file's `stix_name` in the input. `metadata` holds its location,
    timestamp, step and calculation model, from the input's columns of the same names,
    which the `damlive_stix` adapter reads from DamLive's file names; each is None when
    unknown. `timestamp` is naive: the local time of the DamLive run as written in the
    file name, which is the same time zone as DamLive's output time series.
    """

    name: str
    scenarios: list[internal.Scenario]
    geometries: list[internal.Geometry]
    soillayers: list[internal.SoilLayerCollection]
    soils: internal.SoilCollection
    waternets: list[internal.Waternet]
    calculationsettings: list[internal.CalculationSettings]

    metadata: DamLiveMetadata = Field(default_factory=DamLiveMetadata)

    @classmethod
    def from_bytes(
        cls, name: str, content: bytes | bytearray | memoryview, **metadata
    ) -> "StixFile":
        """Read a `.stix` file from its bytes.

        Parameters
        ----------
        name : str
            Name of the file, such as its `stix_name`; used in error messages.
        content : bytes | bytearray | memoryview
            The whole `.stix` file.
        **metadata
            The fields of `DamLiveMetadata`, validated into their types; missing
            ones are None.

        Returns
        -------
        StixFile
            The file's model parts, with its metadata.

        Raises
        ------
        ValueError
            If the content is not a valid `.stix`; the message names the file.
        """
        if not isinstance(content, (bytes, bytearray, memoryview)):
            raise ValueError(
                f"Kan stix-bestand niet lezen: {name}\n"
                f"content is {type(content).__name__}, geen bytes"
            )
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as zf:
                parts = {
                    "scenarios": cls._read_folder(zf, "scenarios", internal.Scenario),
                    "geometries": cls._read_folder(zf, "geometries", internal.Geometry),
                    "soillayers": cls._read_folder(
                        zf, "soillayers", internal.SoilLayerCollection
                    ),
                    # Only soils need `drop_nulls`: DAM Engine writes `null` there
                    # for sub-objects GEOLib requires.
                    "soils": cls._read_json(
                        zf, "soils.json", internal.SoilCollection, drop_nulls=True
                    ),
                    "waternets": cls._read_folder(zf, "waternets", internal.Waternet),
                    "calculationsettings": cls._read_folder(
                        zf, "calculationsettings", internal.CalculationSettings
                    ),
                }
        except (zipfile.BadZipFile, KeyError, ValidationError, ValueError) as e:
            raise ValueError(f"Kan stix-bestand niet lezen: {name}\n{e}") from e

        # GEOLib accepts `null` here, but D-Stability always writes both
        for settings in parts["calculationsettings"]:
            if settings.AnalysisType is None or settings.CalculationType is None:
                raise ValueError(
                    f"Kan stix-bestand niet lezen: {name}\n"
                    f"Rekeninstellingen {settings.Id} zonder AnalysisType of CalculationType"
                )

        try:
            return cls(name=name, **parts, metadata=metadata)
        except ValidationError as e:
            # metadata that doesn't fit its field
            raise ValueError(f"Kan stix-bestand niet lezen: {name}\n{e}") from e

    @staticmethod
    def _read_folder(zf: zipfile.ZipFile, folder: str, structure) -> list:
        """Read every JSON file in a folder of the zip into `structure`, sorted by name."""
        items = []
        for name in sorted(zf.namelist()):
            if name.startswith(f"{folder}/") and name.endswith(".json"):
                items.append(StixFile._read_json(zf, name, structure))
        return items

    @staticmethod
    def _read_json(zf: zipfile.ZipFile, name: str, structure, drop_nulls=False):
        """Read one JSON file of the zip and validate it into `structure` (a GEOLib class).

        With `drop_nulls`, `null` values are removed before validation, so GEOLib's
        defaults apply instead (see `_drop_nulls`).
        """
        data = json.loads(zf.read(name))
        if drop_nulls:
            data = StixFile._drop_nulls(data)
        return structure.model_validate(data)

    @staticmethod
    def _drop_nulls(value):
        """Remove all `null` (None) values from parsed JSON, recursively."""
        if isinstance(value, dict):
            return {
                k: StixFile._drop_nulls(v) for k, v in value.items() if v is not None
            }
        if isinstance(value, list):
            return [StixFile._drop_nulls(v) for v in value]
        return value

    def stages(self) -> Iterator[tuple[internal.Scenario, internal.Stage]]:
        """All stages, with the scenario they belong to."""
        for scenario in self.scenarios:
            for stage in scenario.Stages:
                yield scenario, stage

    def geometry_of(self, stage: internal.Stage) -> internal.Geometry:
        """The geometry the stage refers to."""
        return self._by_id(self.geometries, stage.GeometryId, "geometry")

    def soillayers_of(self, stage: internal.Stage) -> internal.SoilLayerCollection:
        """The stage's own soil-layer collection."""
        return self._by_id(self.soillayers, stage.SoilLayersId, "soil-layer collection")

    def soil_of_layer(
        self, stage: internal.Stage, layer_id: str
    ) -> internal.PersistableSoil | None:
        """The soil of a layer, looked up in the stage's own soil-layer collection."""
        # find the soil id linked to this layer in the stage's soil-layer collection
        soil_id = None
        for soil_layer in self.soillayers_of(stage).SoilLayers:
            if soil_layer.LayerId == layer_id:
                soil_id = soil_layer.SoilId
                break
        if soil_id is None:
            return None

        # find the soil with that id among the model's soils
        for soil in self.soils.Soils:
            if soil.Id == soil_id:
                return soil
        return None

    def waternet_of(self, stage: internal.Stage) -> internal.Waternet:
        """The waternet the stage refers to."""
        return self._by_id(self.waternets, stage.WaternetId, "waternet")

    def settings_of(
        self, calculation: internal.PersistableCalculation
    ) -> internal.CalculationSettings:
        """The calculation settings a calculation refers to."""
        return self._by_id(
            self.calculationsettings,
            calculation.CalculationSettingsId,
            "calculation settings",
        )

    def _by_id(self, items: list, item_id: str | None, kind: str):
        """The item with `Id == item_id`; a KeyError naming the file if there is none."""
        for item in items:
            if item.Id == item_id:
                return item
        raise KeyError(f"Geen {kind} met id {item_id!r} in {self.name}")
