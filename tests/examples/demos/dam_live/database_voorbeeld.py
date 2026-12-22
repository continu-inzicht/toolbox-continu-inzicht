# %% [markdown]
# # Demo DamLive: van belastingen tot database
#
# Scriptversie van `demo_dam_live.ipynb`. Voor de DamLive berekening is een
# DamLive installatie met licentie nodig, voor de laatste stap een Continu
# Inzicht database met de verbindingsgegevens in het `.env` bestand.

# %%
from pathlib import Path

import pandas as pd

from toolbox_continu_inzicht import Config, DataAdapter


def main():
    # ## Ophalen van belastingen vanuit FEWS (voorbeeld HHNK)
    # Configuratie: data_demo/preprocess/loads_fews_grondwater.yaml

    path = Path.joinpath(
        Path.cwd(), "data_demo/preprocess", "loads_fews_grondwater.yaml"
    )
    config = Config(config_path=path)
    config.lees_config()
    data_adapter = DataAdapter(config)

    from toolbox_continu_inzicht.loads.loads_fews.loads_fews import LoadsFews

    loads_fews = LoadsFews(data_adapter=data_adapter)
    try:
        loads_fews.run(input="locaties", output="waterstanden_xml")
        print("Data succesvol opgehaald uit FEWS.")
    except UserWarning as error:
        print(
            f"{error}\nFEWS is niet bereikbaar: gebruik het meegeleverde waterstanden_fews.xml."
        )
    print(data_adapter.input("waterstanden_xml").head())

    # ### De 'actuele' (grond)waterstanden uitlezen op de gedefinieerde momenten

    from toolbox_continu_inzicht.loads import LoadsToMoments

    loads_to_moments = LoadsToMoments(data_adapter=data_adapter)
    loads_to_moments.run(input="waterstanden_xml", output="waterstanden_xml_hourly")

    # ## Voer een DAM-Live berekening uit (DAM-Live installatie met licentie nodig)
    # Configuratie: data_demo/process/run_damlive.yaml
    # Kopieer de waterstanden uit preprocess (FEWS) naar de process map!
    # Zonder DAMLIVE_EXE in het .env bestand slaat het script deze stap over.

    path = Path.joinpath(Path.cwd(), "data_demo/process", "run_damlive.yaml")
    config = Config(config_path=path)
    config.lees_config()
    data_adapter = DataAdapter(config)

    # de eerste input laadt het .env bestand in de globale variabelen
    data_adapter.input("waterstanden_xml_uur")
    damlive_exe = data_adapter.config.global_variables.get("DAMLIVE_EXE")
    if damlive_exe is not None and Path(damlive_exe).is_file():
        from toolbox_continu_inzicht.dam_live import UpdateDamLive

        update_dam_live = UpdateDamLive(data_adapter=data_adapter)
        update_dam_live.run(
            input=["waterstanden_xml_uur", "parameters_bishop_csv"],
            output="output_file",
        )
    else:
        print(
            "DamLive niet gevonden (DAMLIVE_EXE in .env): de berekening wordt "
            "overgeslagen en de meegeleverde resultaten worden gebruikt."
        )

    # ## Verwerk de DAM-Live resultaten
    # Configuratie: data_demo/postprocess/dam_live_parse_config.yaml. Die wijst
    # naar de meegeleverde resultaten in data_demo/postprocess/WV2030_Purmer_resultaten;
    # na een eigen berekening naar ../process/WV2030_Purmer.Calc en
    # ../process/live.OutputTimeSeries.xml.

    path = Path.joinpath(
        Path.cwd(), "data_demo/postprocess", "dam_live_parse_config.yaml"
    )
    config = Config(config_path=path)
    config.lees_config()
    data_adapter = DataAdapter(config)

    from toolbox_continu_inzicht.dam_live import (
        DamLiveStixToTables,
        DamLiveStixToTablesMultiple,
    )
    from toolbox_continu_inzicht.dam_live.stix_to_tables import DAMLIVE_TIMEZONE

    # ### Kies een resultaat op locatie en tijd

    df_stix = data_adapter.input("damlive_results")
    df_selected = df_stix[
        (df_stix["location"] == "PU0013_87074-1_DWP001")
        & (df_stix["timestamp"] == "2024-11-06T07:00:00")
    ]
    data_adapter.set_dataframe_adapter(
        "damlive_selected", df_selected, if_not_exist="create"
    )

    stix_to_tables = DamLiveStixToTables(data_adapter=data_adapter)
    stix_to_tables.run(
        input=["damlive_selected", "colors"],
        output=["merge_soil", "merge_waternet", "merge_calculations"],
    )
    location = stix_to_tables.stix.metadata.location
    timestamp = stix_to_tables.stix.metadata.timestamp

    # ### Koppel de stabiliteitsfactor uit de uitvoer van DamLive
    # DamLive gebruikt UTC+1 in de bestandsnaam; de toolbox leest de uitvoer als UTC.

    df_output = data_adapter.input("damlive_output")
    moment = pd.Timestamp(timestamp, tz=DAMLIVE_TIMEZONE)
    df_corresponding_output = df_output[
        (df_output["measurement_location_code"] == location)
        & (df_output["date_time"] == moment)
    ]
    sf = df_corresponding_output.set_index("parameter_code").loc[
        "StabilityInsideFactor", "value"
    ]

    # ### Plot het resultaat

    stage_id = stix_to_tables.df_merged_soils["stage_id"].iloc[0]
    fig, ax = stix_to_tables.plot_stage(stage_id=stage_id, xlim=(0, 65), ylim=(-15, 6))
    ax.set_title(f"{location} - {timestamp} - StabilityInsideFactor: {sf:.3f}")

    # ## Schrijf de schematisatie naar de Continu Inzicht database
    # De input locations geeft per DamLive-locatie het meetlocatie-ID.

    stix_to_tables_multiple = DamLiveStixToTablesMultiple(data_adapter=data_adapter)
    stix_to_tables_multiple.run(
        input=["damlive_results", "colors", "locations"],
        output=[
            "all_soil",
            "all_waternet",
            "all_calculations",
            "ci_database_damlive_soil",
            "ci_database_damlive_soil_color",
        ],
    )


if __name__ == "__main__":
    main()
