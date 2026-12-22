import warnings
from dataclasses import asdict, fields
from datetime import timedelta, timezone
from typing import TYPE_CHECKING, ClassVar

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.patches import Polygon
from pydantic.dataclasses import dataclass
from shapely.geometry import LineString, Point, Polygon as ShapelyPolygon
from shapely.ops import unary_union

from toolbox_continu_inzicht.base.adapters.input.dam_live.stix import DamLiveMetadata
from toolbox_continu_inzicht.base.base_module import ToolboxBase
from toolbox_continu_inzicht.base.data_adapter import DataAdapter
from toolbox_continu_inzicht.dam_live.stix_file import StixFile

if TYPE_CHECKING:
    from geolib.models.dstability.internal import CalculationSettings, Scenario, Stage

# The toolbox writes DamLive's input time series with `<timeZone>1.0</timeZone>`;
# DamLive writes its output time series and result file names in that time zone.
DAMLIVE_TIMEZONE = timezone(timedelta(hours=1))

STAGE_COLUMNS = ["stage_id", "stage_label", "scenario_id", "scenario_label"]
MERGED_SOIL_COLUMNS = STAGE_COLUMNS + [
    "geometry_id",
    "layer_id",
    "layer_label",
    "points",
    "soillayers_id",
    "soil_id",
    "name",
    "code",
]
MERGED_WATERNET_COLUMNS = STAGE_COLUMNS + [
    "waternet_id",
    "line_type",
    "line_id",
    "line_label",
    "x",
    "z",
    "top_headline_id",
    "bottom_headline_id",
    "content_version",
]
MERGED_CALCULATIONS_COLUMNS = STAGE_COLUMNS + [
    "calculationsettings_id",
    "analysis_type",
    "calculation_type",
    "model_factor_mean",
    "model_factor_std",
    "circle_center_x",
    "circle_center_z",
    "circle_radius",
]
# Required columns of the optional `locations` input, as in the load modules
LOCATIONS_SCHEMA = {
    "measurement_location_code": "object",
    "measurement_location_id": "int64",
}


@dataclass(config={"arbitrary_types_allowed": True})
class DamLiveStixToTables(ToolboxBase):
    """
    Zet één D-Stability `.stix` bestand, zoals een DamLive resultaat, om naar tabellen
    met grondlagen, waterspanningslijnen en glijcirkels, en plot een stage.

    Een DamLive "result" `.stix` bevat alleen de schematisatie en de glijcirkel, geen
    rekenresultaten. De stabiliteitsfactoren staan in de uitvoer van DamLive en zijn te
    koppelen op `location` en `timestamp` in `StixFile.metadata` (zie de DamLive
    documentatie). Voor alle `.stix` bestanden van een DamLive berekening tegelijk is
    er `DamLiveStixToTablesMultiple`.

    Attributes
    ----------
    data_adapter: DataAdapter
        Data adapter voor in- en output
    stix: StixFile | None
        Het `.stix` bestand
    df_merged_soils: pd.DataFrame | None
        Grondlagen per stage, met de punten en de grondsoort van elke laag
    df_merged_waternet: pd.DataFrame | None
        Punten van de stijghoogte- en referentielijnen per stage
    df_merged_calculations: pd.DataFrame | None
        Rekeninstellingen per stage, één rij per glijcirkel
    df_colors: pd.DataFrame | None
        Kleuren per grondsoort en waterlijn
    df_locations: pd.DataFrame | None
        Meetlocatie-ID per DamLive-locatie, uit de optionele input locations
    soil_color_map: dict[str, str]
        Kleur per grondsoortnaam
    water_color_map: dict[str, str]
        Kleur per waterlijnnaam
    input_schema_stix: ClassVar[dict[str, str]]
        Verplichte kolommen van de stix-input
    input_schema_locations: ClassVar[dict[str, str]]
        Verplichte kolommen van de input locations
    """

    data_adapter: DataAdapter

    stix: StixFile | None = None
    df_merged_soils: pd.DataFrame | None = None
    df_merged_waternet: pd.DataFrame | None = None
    df_merged_calculations: pd.DataFrame | None = None
    df_colors: pd.DataFrame | None = None
    df_locations: pd.DataFrame | None = None
    soil_color_map: dict[str, str] = None
    water_color_map: dict[str, str] = None

    input_schema_stix: ClassVar[dict[str, str]] = {
        "stix_name": "text",
        "content": "object",
    }
    input_schema_locations: ClassVar[dict[str, str]] = LOCATIONS_SCHEMA

    def run(self, input: list[str], output: list[str]) -> None:
        """
        Leest één `.stix` bestand via de DataAdapter, bouwt de tabellen en schrijft
        deze naar de opgegeven outputs.

        Parameters
        ----------
        input: list[str]
            Namen van DataAdapter-inputs: [stix, colors], optioneel gevolgd door
            locations. `stix` is van type `damlive_stix` en wijst naar één `.stix`
            bestand, `colors` is een tabel met de kolommen type, name en color.
            `locations` is een tabel met de kolommen measurement_location_code (de
            DamLive-locatie) en measurement_location_id; nodig voor de
            database-uitvoer van damlive_soil.
        output: list[str]
            Namen van DataAdapter-outputs: [merged_soils, merged_waternet,
            merged_calculations], optioneel gevolgd door [damlive_soil,
            damlive_soil_color].

        Raises
        ------
        UserWarning
            Als de stix-input meer dan één `.stix` bestand bevat.

        Notes
        -----
        Is het `.stix` bestand niet te lezen, dan volgt een ValueError die het
        bestand noemt. Met database-tabellen volgt ook een ValueError als de
        stix-input geen `location` of `timestamp` heeft (zie
        `create_df_damlive_soil`); er is dan nog niets geschreven.

        Heeft `input` niet twee of drie namen, of geeft `locations` voor een
        measurement_location_code meer dan één meetlocatie-ID, dan volgt een
        ValueError. Kent `locations` de DamLive-locatie niet, dan volgt een
        KeyError. In beide gevallen is er nog niets geschreven.
        """
        _check_inputs(input)
        stix_files = _read_stix_files(
            self.data_adapter.input(input[0], schema=self.input_schema_stix)
        )
        if len(stix_files) > 1:
            raise UserWarning(
                f"Input '{input[0]}' bevat {len(stix_files)} stix-bestanden, "
                "`DamLiveStixToTables` verwerkt er één. Laat `path` naar één `.stix` "
                "bestand wijzen, of gebruik `DamLiveStixToTablesMultiple` voor een "
                "hele map."
            )
        self.stix = stix_files[next(iter(stix_files))]
        self.df_colors = self.data_adapter.input(input[1])
        if len(input) == 3:
            self.df_locations = _read_locations(
                self.data_adapter.input(input[2], schema=self.input_schema_locations)
            )
        self.build_tables()

        # the database tables first: their adapters check the most configuration,
        # so an error there leaves no partial output
        if len(output) > 3:
            self.data_adapter.output(output[3], self.create_df_damlive_soil())
            self.data_adapter.output(output[4], self.create_df_damlive_soil_color())
        self.data_adapter.output(output[0], self.df_merged_soils)
        self.data_adapter.output(output[1], self.df_merged_waternet)
        self.data_adapter.output(output[2], self.df_merged_calculations)

    def build_tables(self) -> None:
        """
        Bouwt de tabellen en kleurenkaarten uit `stix` en `df_colors`, zonder in- of
        uitvoer. `DamLiveStixToTablesMultiple` gebruikt dit per `.stix` bestand, zodat
        de outputs maar één keer worden geschreven.
        """
        self.df_merged_soils = self.merge_geometries_soils()
        self.df_merged_waternet = self.merge_waternet()
        self.df_merged_calculations = self.merge_calculationsettings()

        self.soil_color_map = (
            self.df_colors[self.df_colors["type"] == "soil"]
            .set_index("name")["color"]
            .to_dict()
        )
        self.water_color_map = (
            self.df_colors[self.df_colors["type"] == "water"]
            .set_index("name")["color"]
            .to_dict()
        )

    def merge_calculationsettings(self) -> pd.DataFrame:
        """
        Rekeninstellingen per stage: voor elke berekening in het scenario van de stage
        de instellingen, met één rij per glijcirkel (Bishop één, UpliftVan twee).
        """
        rows = []
        for scenario, stage in self.stix.stages():
            for calculation in scenario.Calculations:
                settings = self.stix.settings_of(calculation)
                for center_x, center_z, radius in _circles(settings):
                    rows.append(
                        {
                            **_stage_row(scenario, stage),
                            "calculationsettings_id": settings.Id,
                            "analysis_type": settings.AnalysisType.value,
                            "calculation_type": settings.CalculationType.value,
                            "model_factor_mean": settings.ModelFactorMean,
                            "model_factor_std": settings.ModelFactorStandardDeviation,
                            "circle_center_x": center_x,
                            "circle_center_z": center_z,
                            "circle_radius": radius,
                        }
                    )
        return pd.DataFrame(rows, columns=MERGED_CALCULATIONS_COLUMNS)

    def merge_geometries_soils(self) -> pd.DataFrame:
        """
        Grondlagen per stage: de lagen uit de geometrie van de stage, met de
        grondsoort uit de eigen grondlagenverzameling van de stage.
        """
        rows = []
        for scenario, stage in self.stix.stages():
            for layer in self.stix.geometry_of(stage).Layers:
                soil = self.stix.soil_of_layer(stage, layer.Id)
                rows.append(
                    {
                        **_stage_row(scenario, stage),
                        "geometry_id": stage.GeometryId,
                        "layer_id": layer.Id,
                        "layer_label": layer.Label,
                        "points": [point.model_dump() for point in layer.Points],
                        "soillayers_id": stage.SoilLayersId,
                        "soil_id": soil.Id if soil else None,
                        "name": soil.Name if soil else None,
                        "code": soil.Code if soil else None,
                    }
                )
        return pd.DataFrame(rows, columns=MERGED_SOIL_COLUMNS)

    def merge_waternet(self) -> pd.DataFrame:
        """
        Punten van de stijghoogte- en referentielijnen uit het waternet van elke stage.
        """
        rows = []
        for scenario, stage in self.stix.stages():
            waternet = self.stix.waternet_of(stage)
            lines = [("Head", line) for line in waternet.HeadLines]
            lines += [("Reference", line) for line in waternet.ReferenceLines]
            for line_type, line in lines:
                for point in line.Points or []:
                    rows.append(
                        {
                            **_stage_row(scenario, stage),
                            "waternet_id": waternet.Id,
                            "line_type": line_type,
                            "line_id": line.Id,
                            "line_label": line.Label,
                            "x": point.X,
                            "z": point.Z,
                            # only reference lines lie between head lines
                            "top_headline_id": getattr(line, "TopHeadLineId", None),
                            "bottom_headline_id": getattr(
                                line, "BottomHeadLineId", None
                            ),
                            "content_version": waternet.ContentVersion,
                        }
                    )
        df_merged = pd.DataFrame(rows, columns=MERGED_WATERNET_COLUMNS)

        # Sorteren zodat lijnen netjes doorlopen
        df_merged = df_merged.sort_values(
            by=["stage_id", "line_type", "line_id", "x"]
        ).reset_index(drop=True)

        return df_merged

    def _circle_arc(self, cx, cz, r, theta_start, theta_end, n=200):
        angles = np.linspace(theta_start, theta_end, n)
        xs = cx + r * np.cos(angles)
        zs = cz + r * np.sin(angles)
        return LineString(zip(xs, zs))

    def _clip_arc_to_soil(self, arc, soil_union):
        coords = list(arc.coords)
        filtered_coords = []

        inside = False

        for x, z in coords:
            point = Point(x, z)

            in_soil = soil_union.buffer(1e-6).intersects(point)

            if in_soil and not inside:
                inside = True
                filtered_coords.append((x, z))

            elif in_soil and inside:
                filtered_coords.append((x, z))

            elif not in_soil and inside:
                break

        return filtered_coords

    def plot_stage(self, stage_id, xlim, ylim):
        """
        Plot de geometrie van een stage inclusief soils,
        waterlijnen en glijcirkels.
        """

        stage_id = str(stage_id)

        df_stage_soils = self.df_merged_soils[
            self.df_merged_soils["stage_id"] == stage_id
        ]

        df_stage_waternets = self.df_merged_waternet[
            self.df_merged_waternet["stage_id"] == stage_id
        ]

        df_stage_calculations = self.df_merged_calculations[
            self.df_merged_calculations["stage_id"] == stage_id
        ]

        if df_stage_soils.empty:
            raise ValueError(f"Geen soil data gevonden voor stage {stage_id}")

        fig, ax = plt.subplots(figsize=(15, 15))

        # --------------------
        # SOILS
        # --------------------
        plotted_soils = {}
        soil_geoms = []
        for _, row in df_stage_soils.iterrows():
            points = row["points"]
            if not points:
                continue

            polygon_coords = [(p["X"], p["Z"]) for p in points]
            if polygon_coords[0] != polygon_coords[-1]:
                polygon_coords.append(polygon_coords[0])
            soil_geoms.append(ShapelyPolygon(polygon_coords))
            soil_name = row["name"]

            if soil_name in self.soil_color_map:
                color = self.soil_color_map[soil_name]
            else:
                warnings.warn(
                    f"Geen kleur gevonden voor soil '{soil_name}' in color map.",
                    stacklevel=2,
                )
                color = "#cccccc"  # fallback grijs

            poly = Polygon(
                polygon_coords,
                closed=True,
                facecolor=color,
                edgecolor="k",
                alpha=1,
            )
            ax.add_patch(poly)

            soil_name = row["name"]
            if soil_name not in plotted_soils:
                plotted_soils[soil_name] = color

        soil_union = unary_union(soil_geoms)
        # --------------------
        # WATERLIJNEN
        # --------------------
        plotted_lines = {}

        for line_id, df_line in df_stage_waternets.groupby("line_id"):
            xs = df_line["x"].tolist()
            zs = df_line["z"].tolist()

            line_label = df_line["line_label"].iloc[0]

            if line_label in self.water_color_map:
                color = self.water_color_map[line_label]
            else:
                warnings.warn(
                    f"Geen kleur gevonden voor waterlijn '{line_label}' in color map. Gebruik fallbackkleur grijs.",
                    stacklevel=2,
                )
                color = "#cccccc"  # fallback grijs

            ax.plot(xs, zs, color=color, linewidth=2)

            if line_label not in plotted_lines:
                plotted_lines[line_label] = color

        # --------------------
        # GLIJCIRKELS
        # --------------------

        circles = df_stage_calculations.dropna(
            subset=["circle_center_x", "circle_center_z"]
        )

        circles = circles.sort_values("circle_center_x")

        if len(circles) == 1:
            row = circles.iloc[0]

            cx = row["circle_center_x"]
            cz = row["circle_center_z"]
            r = row["circle_radius"]

            if pd.notna(r):
                arc = self._circle_arc(cx, cz, r, -np.pi, 0)
                filtered_coords = self._clip_arc_to_soil(arc, soil_union)

                if len(filtered_coords) > 1:
                    xs, zs = zip(*filtered_coords)
                    ax.plot(xs, zs, color="red", linewidth=2)

        elif len(circles) == 2:
            row1 = circles.iloc[0]
            row2 = circles.iloc[1]

            cx1 = row1["circle_center_x"]
            cz1 = row1["circle_center_z"]
            r1 = row1["circle_radius"]

            cx2 = row2["circle_center_x"]
            cz2 = row2["circle_center_z"]

            if pd.notna(r1):
                # diepste punt cirkel 1
                z_tangent = cz1 - r1

                # radius cirkel 2
                r2 = cz2 - z_tangent

                # cirkel 1 (links naar tangent)
                arc1 = self._circle_arc(cx1, cz1, r1, -np.pi, -np.pi / 2)

                # tangent
                tangent = LineString([(cx1, z_tangent), (cx2, z_tangent)])

                # cirkel 2 (van tangent omhoog)
                arc2 = self._circle_arc(cx2, cz2, r2, -np.pi / 2, 0)

                # cirkel 1
                filtered_coords1 = self._clip_arc_to_soil(arc1, soil_union)
                if len(filtered_coords1) > 1:
                    xs, zs = zip(*filtered_coords1)
                    ax.plot(xs, zs, color="red", linewidth=2)

                # tangent
                xs, zs = tangent.xy
                ax.plot(xs, zs, color="red", linewidth=2)

                # cirkel 2
                filtered_coords2 = self._clip_arc_to_soil(arc2, soil_union)
                if len(filtered_coords2) > 1:
                    xs, zs = zip(*filtered_coords2)
                    ax.plot(xs, zs, color="red", linewidth=2)

        # --------------------
        # LEGENDS
        # --------------------

        # --- Soils legend ---
        soil_legend = None
        if plotted_soils:
            soil_handles = [
                plt.Line2D([0], [0], color=c, lw=10) for c in plotted_soils.values()
            ]
            soil_legend = ax.legend(
                soil_handles,
                plotted_soils.keys(),
                title="Soil type",
                loc="upper right",
                bbox_to_anchor=(1.0, 1.0),
            )
            ax.add_artist(soil_legend)

        # --- Water legend ---
        water_legend = None
        if plotted_lines:
            line_handles = [
                plt.Line2D([0], [0], color=c, lw=2) for c in plotted_lines.values()
            ]
            water_legend = ax.legend(
                line_handles,
                plotted_lines.keys(),
                title="Water lines",
                loc="upper right",
                bbox_to_anchor=(1.0, 0.5),
            )
            ax.add_artist(water_legend)

        # --- Slip surface legend ---
        circle_legend = None

        if not circles.empty:
            circle_handles = [plt.Line2D([0], [0], color="red", lw=2)]

            circle_labels = ["Slip surface"]

            circle_legend = ax.legend(
                circle_handles,
                circle_labels,
                title="Slip Surface",
                loc="upper right",
                bbox_to_anchor=(1.0, 0.15),
            )

            ax.add_artist(circle_legend)

        ax.set_xlim(xlim)
        ax.set_ylim(ylim)
        ax.set_xlabel("X")
        ax.set_ylabel("Z")
        ax.set_title(f"Stage {stage_id}")
        ax.set_aspect("equal")
        plt.grid(True)
        plt.tight_layout()
        return fig, ax

    # ---------------------------------------------------------------------------
    # Hulpfunctie: creeer df_soil vanuit de DAMlive dataframes
    # ---------------------------------------------------------------------------

    def create_df_damlive_soil(self) -> pd.DataFrame:
        """
        Bouw het DataFrame op dat overeenkomt met de tabel ``data_damlive_soil``.

        Returns
        -------
        pd.DataFrame
            DataFrame klaar om naar data_damlive_soil te schrijven, met kolommen:
            location, measurement_location_id (alleen met de input locations),
            itemid, layername, soils.color, datetime, index, x, y, z.
            `location` is de DamLive-locatie uit de stix-input,
            `measurement_location_id` het meetlocatie-ID dat `locations` daarvoor
            geeft. De database-uitvoeradapter schrijft ze als `damlivelocation` en
            `measuringstationid`, en vult `parameterid` uit de yaml-configuratie.

        Raises
        ------
        ValueError
            Als de stix-input geen `location` of `timestamp` heeft: zonder die twee
            zijn de grondlagen niet aan de uitvoer van DamLive te koppelen. De
            melding noemt het bestand.
        KeyError
            Als de input locations de DamLive-locatie niet kent.
        """
        missing = _missing_location_or_time(self.stix)
        if missing:
            raise ValueError(
                f"Kan data_damlive_soil niet maken voor {self.stix.name}: de "
                f"stix-input heeft geen {' en '.join(missing)}, dus de grondlagen zijn "
                "niet aan de uitvoer van DamLive te koppelen."
            )
        # Rekenmoment van DamLive in epoch milliseconden (since 1970-01-01 UTC)
        moment = self.stix.metadata.timestamp.replace(tzinfo=DAMLIVE_TIMEZONE)
        epoch_ms = int(moment.timestamp() * 1000)

        rijen: list[dict] = []

        for _, stage in self.stix.stages():
            for layer in self.stix.geometry_of(stage).Layers:
                soil = self.stix.soil_of_layer(stage, layer.Id)
                if soil is None:
                    # Geen grondsoort gevonden; laag overslaan
                    continue

                # Genereer één rij per punt in de geometrie
                for punt_index, punt in enumerate(layer.Points):
                    rijen.append(
                        {
                            "location": self.stix.metadata.location,
                            "itemid": int(layer.Id),  # uniek ID per laag
                            "layername": soil.Name,
                            "soils.color": None,  # leeglaten conform specificatie
                            "datetime": epoch_ms,
                            "index": punt_index,
                            "x": float(punt.X),
                            "y": 0.0,  # altijd 0 (2D-profiel)
                            "z": float(punt.Z),
                        }
                    )

        df_soil = pd.DataFrame(rijen)

        if self.df_locations is not None and not df_soil.empty:
            location = self.stix.metadata.location
            station_ids = self.df_locations.set_index("measurement_location_code")[
                "measurement_location_id"
            ]
            if location not in station_ids:
                raise KeyError(
                    f"De input locations heeft geen measurement_location_code "
                    f"{location!r} ({self.stix.name}), dus geen meetlocatie-ID voor "
                    "deze DamLive-locatie."
                )
            df_soil.insert(1, "measurement_location_id", station_ids[location])

        # Zorg voor het juiste kolomtype
        if not df_soil.empty:
            df_soil["itemid"] = df_soil["itemid"].astype("int64")
            df_soil["datetime"] = df_soil["datetime"].astype("int64")
            df_soil["index"] = df_soil["index"].astype("int64")
            df_soil["x"] = df_soil["x"].astype("float64")
            df_soil["y"] = df_soil["y"].astype("float64")
            df_soil["z"] = df_soil["z"].astype("float64")

        return df_soil

    # ---------------------------------------------------------------------------
    # Hulpfunctie: creeer df_soil_color vanuit colors DataFrame
    # ---------------------------------------------------------------------------

    def create_df_damlive_soil_color(self) -> pd.DataFrame:
        """
        Bouw het DataFrame op dat overeenkomt met de tabel ``data_damlive_soil_color``.

        Returns
        -------
        pd.DataFrame
            DataFrame klaar om naar data_damlive_soil_color te schrijven, met kolommen:
            soil_name, r, g, b, color, stb_name

        Raises
        ------
        ValueError
            Als er geen rijen met type='soil' gevonden worden in het colors DataFrame.
        """
        # Filter op rijen waar type == 'soil'
        df_soil_colors = self.df_colors[self.df_colors["type"] == "soil"].copy()

        if df_soil_colors.empty:
            raise ValueError(
                "Geen rijen met type='soil' gevonden in het colors DataFrame. "
                "Controleer of de kolom 'type' correct is gevuld."
            )

        rijen: list[dict] = []
        for _, rij in df_soil_colors.iterrows():
            hex_code = str(rij["color"]).strip()
            r, g, b = _hex_naar_rgb(hex_code)

            rijen.append(
                {
                    "soil_name": rij["name"],
                    "r": r,
                    "g": g,
                    "b": b,
                    "color": hex_code if hex_code.startswith("#") else f"#{hex_code}",
                    "stb_name": rij["name"],  # zelfde waarde als soil_name
                }
            )

        df_color = pd.DataFrame(rijen)

        if not df_color.empty:
            df_color["r"] = df_color["r"].astype("int64")
            df_color["g"] = df_color["g"].astype("int64")
            df_color["b"] = df_color["b"].astype("int64")

        return df_color


@dataclass(config={"arbitrary_types_allowed": True})
class DamLiveStixToTablesMultiple(ToolboxBase):
    """
    Zet alle `.stix` bestanden van een DamLive berekening, zoals de map
    `{project_naam}.Calc`, in één keer om naar tabellen.

    Werkt zoals de andere `*Multiple` modules: per `.stix` bestand bouwt
    `DamLiveStixToTables` de tabellen, die hier onder elkaar worden gezet. Elke rij
    begint met kolommen die aangeven uit welk bestand ze komt: `stix_name` (de
    naam van het bestand in de stix-input) en `location`, `timestamp`,
    `step` en `calculation_model` uit de stix-input. Die kolommen zijn nodig omdat
    elke DamLive `.stix` dezelfde interne ID's gebruikt voor stages, lagen en
    berekeningen. Om één resultaat te plotten, gebruik `DamLiveStixToTables` op dat
    bestand.

    Attributes
    ----------
    data_adapter: DataAdapter
        Data adapter voor in- en output
    df_merged_soils: pd.DataFrame | None
        Grondlagen per bestand en stage
    df_merged_waternet: pd.DataFrame | None
        Punten van de stijghoogte- en referentielijnen per bestand en stage
    df_merged_calculations: pd.DataFrame | None
        Rekeninstellingen per bestand en stage, één rij per glijcirkel
    df_colors: pd.DataFrame | None
        Kleuren per grondsoort en waterlijn
    df_locations: pd.DataFrame | None
        Meetlocatie-ID per DamLive-locatie, uit de optionele input locations
    input_schema_stix: ClassVar[dict[str, str]]
        Verplichte kolommen van de stix-input
    input_schema_locations: ClassVar[dict[str, str]]
        Verplichte kolommen van de input locations
    """

    data_adapter: DataAdapter

    df_merged_soils: pd.DataFrame | None = None
    df_merged_waternet: pd.DataFrame | None = None
    df_merged_calculations: pd.DataFrame | None = None
    df_colors: pd.DataFrame | None = None
    df_locations: pd.DataFrame | None = None

    input_schema_stix: ClassVar[dict[str, str]] = {
        "stix_name": "text",
        "content": "object",
    }
    input_schema_locations: ClassVar[dict[str, str]] = LOCATIONS_SCHEMA

    def run(self, input: list[str], output: list[str]) -> None:
        """
        Leest de `.stix` bestanden via de DataAdapter, bouwt per bestand de tabellen,
        zet ze onder elkaar en schrijft ze één keer naar de opgegeven outputs.

        Parameters
        ----------
        input: list[str]
            Namen van DataAdapter-inputs: [stix, colors], optioneel gevolgd door
            locations. `stix` is van type `damlive_stix` en wijst naar een map of
            naar één `.stix` bestand, `colors` is een tabel met de kolommen type,
            name en color. `locations` is een tabel met de kolommen
            measurement_location_code (de DamLive-locatie) en
            measurement_location_id; nodig voor de database-uitvoer van damlive_soil.
        output: list[str]
            Namen van DataAdapter-outputs: [merged_soils, merged_waternet,
            merged_calculations], optioneel gevolgd door [damlive_soil,
            damlive_soil_color].

        Notes
        -----
        De tabel voor `data_damlive_soil` heeft een vast schema. De rijen van een
        bestand zijn te herkennen aan `location` (in de database `damlivelocation`)
        en `datetime`. Bestanden met dezelfde locatie en hetzelfde tijdstip, zoals
        Bishop en UpliftVan van één DamLive berekening, delen hun geometrie: hun
        grondlaagrijen worden één keer geschreven. Verschillen ze toch, dan volgt een
        ValueError. De kleurentabel hangt alleen van `colors` af en wordt één keer gemaakt.
        De database-tabellen worden als eerste geschreven, zodat een fout daarin
        geen half geschreven uitvoer achterlaat.

        Elk bestand van een DamLive berekening hoort een `location` en `timestamp` te
        hebben. Ontbreekt een van beide in de stix-input, dan volgt zonder
        database-tabellen per bestand een UserWarning, en blijven die kolommen leeg.
        Met database-tabellen volgt een ValueError die het eerste zo'n bestand noemt
        (zie `create_df_damlive_soil`), voordat er iets geschreven wordt.

        Met de input locations krijgt de tabel voor `data_damlive_soil` per rij het
        meetlocatie-ID van de DamLive-locatie. Een locatie die `locations` niet kent
        geeft een KeyError, een measurement_location_code met meer dan één
        meetlocatie-ID een ValueError; beide voordat er iets geschreven wordt.
        """
        _check_inputs(input)
        stix_files = _read_stix_files(
            self.data_adapter.input(input[0], schema=self.input_schema_stix)
        )
        self.df_colors = self.data_adapter.input(input[1])
        if len(input) == 3:
            self.df_locations = _read_locations(
                self.data_adapter.input(input[2], schema=self.input_schema_locations)
            )
        write_database_tables = len(output) > 3

        # every file of a DamLive run should give location and time; the database
        # tables refuse a file without them (see `create_df_damlive_soil`)
        if not write_database_tables:
            for name, stix in stix_files.items():
                if missing := _missing_location_or_time(stix):
                    msg = f"{name}: geen {' en '.join(missing)} in de stix-input"
                    warnings.warn(msg, UserWarning)

        soils = []
        waternets = []
        calculations = []
        damlive_soils = {}
        for name in stix_files:
            # The input has read every file already; build the tables without the
            # single module's own input and output.
            tables = DamLiveStixToTables(
                data_adapter=self.data_adapter,
                stix=stix_files[name],
                df_colors=self.df_colors,
                df_locations=self.df_locations,
            )
            tables.build_tables()
            # which file each row comes from: the internal IDs repeat across files
            identifying = {"stix_name": name, **asdict(tables.stix.metadata)}
            soils.append(_prepend(tables.df_merged_soils, identifying))
            waternets.append(_prepend(tables.df_merged_waternet, identifying))
            calculations.append(_prepend(tables.df_merged_calculations, identifying))
            if write_database_tables:
                damlive_soils[name] = tables.create_df_damlive_soil()

        self.df_merged_soils = pd.concat(soils, ignore_index=True)
        self.df_merged_waternet = pd.concat(waternets, ignore_index=True)
        self.df_merged_calculations = pd.concat(calculations, ignore_index=True)
        # the database tables first: a conflict between files or an error in their
        # adapters' configuration then leaves no partial output
        if write_database_tables:
            df_damlive_soil = _one_soil_table_per_moment(damlive_soils)
            df_damlive_soil_color = DamLiveStixToTables(
                data_adapter=self.data_adapter, df_colors=self.df_colors
            ).create_df_damlive_soil_color()
            self.data_adapter.output(output[3], df_damlive_soil)
            self.data_adapter.output(output[4], df_damlive_soil_color)
        self.data_adapter.output(output[0], self.df_merged_soils)
        self.data_adapter.output(output[1], self.df_merged_waternet)
        self.data_adapter.output(output[2], self.df_merged_calculations)


def _read_stix_files(df: pd.DataFrame) -> dict[str, StixFile]:
    """
    Lees elke rij van de stix-input in als een `StixFile`.

    Parameters
    ----------
    df: pd.DataFrame
        De stix-input, één rij per `.stix` bestand, met de kolommen van
        `input_schema_stix`:

        - `stix_name`: de naam van het bestand, uniek en niet leeg.
        - `content`: de inhoud van het `.stix` bestand, als bytes.

        Optionele kolommen:

        - `stix_path`: waar het bestand vandaan komt; alleen voor foutmeldingen.
        - `location`, `timestamp`, `step` en `calculation_model`: de metadata van
          DamLive (zie `DamLiveMetadata`). Een lege cel telt als niet gegeven.

    Returns
    -------
    dict[str, StixFile]
        De ingelezen bestanden, per `stix_name`.

    Raises
    ------
    ValueError
        Als een `stix_name` leeg of dubbel is, of een bestand niet te lezen is.
    """
    names = df["stix_name"].fillna("").astype(str).str.strip()
    unnamed = df.index[names == ""].tolist()
    if unnamed:
        raise ValueError(f"Stix-input heeft rijen zonder stix_name: {unnamed}")
    duplicates = df["stix_name"][df["stix_name"].duplicated()].unique()
    if len(duplicates):
        raise ValueError(
            f"Dubbele stix_name in stix-input: {', '.join(map(str, duplicates))}"
        )

    stix_files = {}
    for row in df.to_dict("records"):
        metadata = {
            field.name: row[field.name]
            for field in fields(DamLiveMetadata)
            if field.name in row and not pd.isna(row[field.name])
        }
        # pydantic keeps a pandas Timestamp as it is; make it a plain datetime.
        # Other values, such as text, are left to pydantic's validation.
        if isinstance(metadata.get("timestamp"), pd.Timestamp):
            metadata["timestamp"] = metadata["timestamp"].to_pydatetime()
        name = row["stix_name"]
        try:
            stix_files[name] = StixFile.from_bytes(name, row["content"], **metadata)
        except ValueError as e:
            if pd.isna(row.get("stix_path")):
                raise
            raise ValueError(f"{e}\nPad: {row['stix_path']}") from e
    return stix_files


def _check_inputs(input: list[str]) -> None:
    """Controleer dat `input` [stix, colors] is, optioneel gevolgd door locations."""
    if len(input) not in (2, 3):
        raise ValueError(
            f"Verwacht als input [stix, colors] of [stix, colors, locations], "
            f"niet {input}."
        )


def _read_locations(df: pd.DataFrame) -> pd.DataFrame:
    """
    De input locations, met één rij per `measurement_location_code`.

    Parameters
    ----------
    df: pd.DataFrame
        De input locations, met de kolommen `measurement_location_code` (de
        DamLive-locatie) en `measurement_location_id` (het meetlocatie-ID). Andere
        kolommen worden genegeerd.

    Returns
    -------
    pd.DataFrame
        De twee kolommen, zonder herhaalde rijen.

    Raises
    ------
    ValueError
        Als een `measurement_location_code` meer dan één meetlocatie-ID heeft.
    """
    df = df[list(LOCATIONS_SCHEMA)].drop_duplicates()
    codes = df["measurement_location_code"]
    conflicting = codes[codes.duplicated()].unique()
    if len(conflicting):
        raise ValueError(
            "De input locations geeft meer dan één measurement_location_id voor "
            f"{', '.join(map(str, conflicting))}."
        )
    return df


def _missing_location_or_time(stix: StixFile) -> list[str]:
    """Welke van `location` en `timestamp` de stix-input voor `stix` niet geeft."""
    missing = []
    for key in ["location", "timestamp"]:
        if getattr(stix.metadata, key) is None:
            missing.append(key)
    return missing


def _one_soil_table_per_moment(soil_tables: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """
    Zet de grondlaagtabellen onder elkaar, met één tabel per locatie en tijdstip.

    Parameters
    ----------
    soil_tables: dict[str, pd.DataFrame]
        Per `stix_name` de tabel van `create_df_damlive_soil`.

    Returns
    -------
    pd.DataFrame
        De tabellen onder elkaar, zonder herhaalde locatie en tijdstip.

    Raises
    ------
    ValueError
        Als twee bestanden met dezelfde locatie en hetzelfde tijdstip
        verschillende grondlagen hebben.
    """
    per_moment: dict[tuple, tuple[str, pd.DataFrame]] = {}
    for name, soil in soil_tables.items():
        if soil.empty:
            continue
        # one file has one location and one datetime
        moment = (soil["location"].iloc[0], soil["datetime"].iloc[0])
        if moment not in per_moment:
            per_moment[moment] = (name, soil)
        elif not per_moment[moment][1].equals(soil):
            raise ValueError(
                f"{per_moment[moment][0]} en {name} hebben dezelfde locatie en "
                "hetzelfde tijdstip maar andere grondlagen. data_damlive_soil kan "
                "ze niet uit elkaar houden."
            )
    # all tables empty: pass them on, so the soil output reports the empty table
    kept = [soil for _, soil in per_moment.values()] or list(soil_tables.values())
    return pd.concat(kept, ignore_index=True)


def _prepend(df: pd.DataFrame, columns: dict) -> pd.DataFrame:
    """Een kopie van `df` met `columns` als eerste kolommen, dezelfde waarde per rij."""
    df = df.copy()
    for position, (column, value) in enumerate(columns.items()):
        df.insert(position, column, value)
    return df


# TODO verplaats naar utils
def _hex_naar_rgb(hex_code: str) -> tuple[int, int, int]:
    """Converteer HEX kleurcode naar (R, G, B) integers."""
    hex_code = str(hex_code).strip().lstrip("#")
    if len(hex_code) != 6:
        return (128, 128, 128)  # fallback grijs bij ongeldige code
    r = int(hex_code[0:2], 16)
    g = int(hex_code[2:4], 16)
    b = int(hex_code[4:6], 16)
    return r, g, b


def _stage_row(scenario: "Scenario", stage: "Stage") -> dict:
    """De stage-kolommen die elke tabel begint."""
    return {
        "stage_id": stage.Id,
        "stage_label": stage.Label,
        "scenario_id": scenario.Id,
        "scenario_label": scenario.Label,
    }


def _circles(settings: "CalculationSettings") -> list[tuple]:
    """De glijcirkels (center x, center z, straal) die DamLive in de instellingen schreef.

    Bishop heeft één cirkel. UpliftVan heeft er twee, waarvan alleen de eerste een
    straal heeft: de tweede raakt dezelfde horizontale lijn (zie `plot_stage`).
    Andere analysetypes geven geen cirkels.
    """
    from geolib.models.dstability.internal import AnalysisTypeEnum

    circles = []
    if (
        settings.AnalysisType == AnalysisTypeEnum.BISHOP
        and settings.Bishop
        and settings.Bishop.Circle
    ):
        circle = settings.Bishop.Circle
        circles.append((circle.Center.X, circle.Center.Z, circle.Radius))
    elif settings.AnalysisType == AnalysisTypeEnum.UPLIFT_VAN and settings.UpliftVan:
        plane = settings.UpliftVan.SlipPlane
        if plane and plane.FirstCircleCenter:
            center = plane.FirstCircleCenter
            circles.append((center.X, center.Z, plane.FirstCircleRadius))
        if plane and plane.SecondCircleCenter:
            center = plane.SecondCircleCenter
            circles.append((center.X, center.Z, None))
    return circles
