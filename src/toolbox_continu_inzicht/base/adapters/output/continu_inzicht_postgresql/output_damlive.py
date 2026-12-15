"""
DataAdapter voor het wegschrijven van DAMlive grondlaag- en kleurdata
naar de Continu Inzicht PostgreSQL-database.

Doeltabellen:
    - data_damlive_soil       : grondlagen
    - data_damlive_soil_color : kleurwaarden per grondsoort (uit colors.csv)

Brondata:
    - df_geometries  : geometry_id, layer_id, layer_label, points (list[{X, Z}])
    - df_soillayers  : soillayers_id, layer_id, soil_id
    - df_soils       : soil_id, name
    - df_stages      : stage_id, geometry_id, soillayers_id, ...
    - df_colors      : type, color  (colours.csv gefilterd op type=='soil')

Gebruik (yaml config voorbeeld):
    type: ci_postgresql_damlive_soil
    database: "continuinzicht"
    schema: "continuinzicht_demo_damlive"
    parameter_id: <parameter-id>
    measurement_location_ids:
        <damlive-locatie>: <meetlocatie-id>

    type: ci_postgresql_damlive_soil_color
    database: "continuinzicht"
    schema: "continuinzicht_demo_damlive"
"""

from __future__ import annotations

import pandas as pd
import sqlalchemy


# ---------------------------------------------------------------------------
# DataAdapter: output_ci_postgresql_damlive_soil
# ---------------------------------------------------------------------------


def output_ci_postgresql_damlive_soil(
    output_config: dict,
    df: pd.DataFrame,
) -> None:
    """
    Schrijft grondlaagdata voor DAMlive naar de Continu Inzicht database
    (tabel: data_damlive_soil).

    De adapter zet bij elke rij `measuringstationid`: het meetlocatie-ID dat
    `measurement_location_ids` voor de DamLive-locatie (`location`) geeft. De
    DamLive-locatie zelf komt in `damlivelocation`, zodat DamLive-profielen met
    hetzelfde meetlocatie-ID uit elkaar te houden zijn. `parameterid` krijgt voor
    alle rijen `parameter_id`. Beide ID's komen uit de uitvoerconfiguratie.
    Het verwachte DataFrame (``df``) heeft de volgende kolommen:

    - location           : str    – DamLive-locatie uit de stix-input
    - itemid             : int64  – uniek laag-ID (= layer_id uit geometries)
    - layername          : str    – naam van de grondsoort (uit soils.name)
    - soils.color        : str    – leeg laten (None / NaN)
    - datetime           : int64  – rekenmoment van DamLive als epoch milliseconden
    - index              : int64  – volgnummer van het punt binnen de laag (start bij 0)
    - x                  : float64 – X-coördinaat van het punt
    - y                  : float64 – altijd 0.0 (2D-dwarsprofiel)
    - z                  : float64 – Z-coördinaat / hoogte van het punt

    Yaml-configuratie voorbeeld::

        type: ci_postgresql_damlive_soil
        database: "continuinzicht"
        schema: "continuinzicht_demo_damlive"
        parameter_id: <parameter-id>
        measurement_location_ids:
            <damlive-locatie>: <meetlocatie-id>

    Parameters
    ----------
    output_config : dict
        Configuratiedict met database-verbindingsgegevens en schema/tabel-naam.
        Verwachte sleutels in .env: postgresql_user, postgresql_password,
        postgresql_host, postgresql_port.
        Verwachte sleutels in yaml: database, schema, parameter_id (geheel getal)
        en measurement_location_ids (per DamLive-locatie een geheel getal).
    df : pd.DataFrame
        DataFrame met de grondlaagdata (zie kolombeschrijving hierboven).
        Gebruik :meth:`DamLiveStixToTables.create_df_damlive_soil` om dit DataFrame aan te maken.

    Raises
    ------
    KeyError
        Als verplichte configuratiesleutels of de kolom `location` ontbreken, of
        als `measurement_location_ids` een DamLive-locatie niet kent.
    ValueError
        Als het DataFrame leeg is, een rij geen DamLive-locatie heeft of een
        geconfigureerd ID geen geheel getal is.
    """
    if df.empty:
        raise ValueError(
            "Het aangeboden DataFrame is leeg. "
            "Controleer of de DAMlive bestanden correct zijn ingelezen."
        )

    table = output_config.get("table", "data_damlive_soil")
    schema = output_config["schema"]
    if_exists = output_config.get("if_exists", "replace")

    verplichte_sleutels = [
        "postgresql_user",
        "postgresql_password",
        "postgresql_host",
        "postgresql_port",
        "database",
    ]
    ontbrekend = [k for k in verplichte_sleutels if k not in output_config]
    if ontbrekend:
        raise KeyError(
            f"De volgende verplichte sleutels ontbreken in output_config: {ontbrekend}. "
            "Controleer het .env-bestand en de yaml-configuratie."
        )

    for setting in ("parameter_id", "measurement_location_ids"):
        if setting not in output_config:
            raise KeyError(
                f"Stel '{setting}' in bij de uitvoeradapter van type "
                "ci_postgresql_damlive_soil in de yaml-configuratie."
            )
    parameter_id = output_config["parameter_id"]
    # bool is a subclass of int, but True is no valid ID
    if type(parameter_id) is not int:
        raise ValueError(
            f"parameter_id moet een geheel getal zijn, niet {parameter_id!r}."
        )
    station_ids = output_config["measurement_location_ids"]
    if not isinstance(station_ids, dict):
        raise ValueError(
            "measurement_location_ids moet per DamLive-locatie een meetlocatie-ID "
            f"geven, niet {station_ids!r}."
        )
    for location, station_id in station_ids.items():
        if type(station_id) is not int:
            raise ValueError(
                f"measurement_location_ids moet voor {location} een geheel getal "
                f"geven, niet {station_id!r}."
            )
    if "location" not in df:
        raise KeyError(
            "Het DataFrame mist de kolom 'location' met de DamLive-locatie per rij."
        )
    if df["location"].isna().any():
        raise ValueError(
            "Grondlaagrijen zonder DamLive-locatie: de stix-input heeft geen "
            "`location` voor dat bestand, dus measurement_location_ids kan er geen "
            "meetlocatie-ID aan koppelen."
        )
    unknown = [loc for loc in df["location"].unique() if loc not in station_ids]
    if unknown:
        raise KeyError(
            f"measurement_location_ids geeft geen meetlocatie-ID voor {unknown}."
        )

    # the IDs first; location gives measuringstationid and stays as damlivelocation,
    # so profiles that share a measurement location stay apart; incoming IDs are
    # replaced
    id_columns = ["measuringstationid", "damlivelocation", "parameterid"]
    soil_columns = [c for c in df.columns if c not in ("location", *id_columns)]
    df_with_ids = df[soil_columns].assign(
        measuringstationid=df["location"].map(station_ids),
        damlivelocation=df["location"],
        parameterid=parameter_id,
    )[[*id_columns, *soil_columns]]

    url = (
        f"postgresql://{output_config['postgresql_user']}"
        f":{output_config['postgresql_password']}"
        f"@{output_config['postgresql_host']}"
        f":{int(output_config['postgresql_port'])}"
        f"/{output_config['database']}"
    )
    engine = sqlalchemy.create_engine(url)

    try:
        df_with_ids.to_sql(
            name=table,
            con=engine,
            schema=schema,
            if_exists=if_exists,
            index=False,
        )
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# DataAdapter: output_ci_postgresql_damlive_soil_color
# ---------------------------------------------------------------------------


def output_ci_postgresql_damlive_soil_color(
    output_config: dict,
    df: pd.DataFrame,
) -> None:
    """
    Schrijft kleurdata voor grondsoorten naar de Continu Inzicht database
    (tabel: data_damlive_soil_color).

    Het verwachte DataFrame (``df``) heeft de volgende kolommen:

    - soil_name : str   – naam van de grondsoort (kolom 'name' uit colors.csv
                          waar kolom 'type' == 'soil')
    - r         : int64 – rood-component van de RGB-kleur (0-255)
    - g         : int64 – groen-component van de RGB-kleur (0-255)
    - b         : int64 – blauw-component van de RGB-kleur (0-255)
    - color     : str   – HEX kleurcode (bijv. '#A0522D') uit colors.csv
    - stb_name  : str   – zelfde waarde als soil_name

    Yaml-configuratie voorbeeld::

        type: ci_postgresql_damlive_soil_color
        database: "continuinzicht"
        schema: "continuinzicht_demo_damlive"

    Parameters
    ----------
    output_config : dict
        Configuratiedict met database-verbindingsgegevens en schema/tabel-naam.
        Verwachte sleutels in .env: postgresql_user, postgresql_password,
        postgresql_host, postgresql_port.
        Verwachte sleutels in yaml: database, schema.
    df : pd.DataFrame
        DataFrame met de kleurdata (zie kolombeschrijving hierboven).
        Gebruik :func:`bouw_df_damlive_soil_color` om dit DataFrame aan te maken.

    Raises
    ------
    KeyError
        Als verplichte configuratiesleutels ontbreken.
    ValueError
        Als het DataFrame leeg is.
    """
    if df.empty:
        raise ValueError(
            "Het aangeboden DataFrame is leeg. "
            "Controleer of colors.csv correct is ingelezen en type=='soil' rijen bevat."
        )

    table = output_config.get("table", "data_damlive_soil_color")
    schema = output_config["schema"]
    if_exists = output_config.get("if_exists", "replace")

    verplichte_sleutels = [
        "postgresql_user",
        "postgresql_password",
        "postgresql_host",
        "postgresql_port",
        "database",
    ]
    ontbrekend = [k for k in verplichte_sleutels if k not in output_config]
    if ontbrekend:
        raise KeyError(
            f"De volgende verplichte sleutels ontbreken in output_config: {ontbrekend}. "
            "Controleer het .env-bestand en de yaml-configuratie."
        )

    url = (
        f"postgresql://{output_config['postgresql_user']}"
        f":{output_config['postgresql_password']}"
        f"@{output_config['postgresql_host']}"
        f":{int(output_config['postgresql_port'])}"
        f"/{output_config['database']}"
    )
    engine = sqlalchemy.create_engine(url)

    try:
        df.to_sql(
            name=table,
            con=engine,
            schema=schema,
            if_exists=if_exists,
            index=False,
        )
    finally:
        engine.dispose()
