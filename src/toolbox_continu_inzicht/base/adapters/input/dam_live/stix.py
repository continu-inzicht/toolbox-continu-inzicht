"""DataAdapter input type `damlive_stix`: reads D-Stability `.stix` files, such as
DamLive's result files, as bytes, with the metadata in DamLive's file names.

The adapter reads the source only. Unzipping and validating the files is done by the
DamLive module (`toolbox_continu_inzicht.dam_live`).
"""

import re
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd


@dataclass
class DamLiveMetadata:
    """Locatie, tijdstip, stap en rekenmodel van een DamLive berekening.

    DamLive zet deze gegevens in de bestandsnaam van elk resultaat; `from_name` leest
    ze daaruit. Voor bestanden die de DamLive naamgeving niet volgen zijn ze None.
    De velden zijn ook de metadata-kolommen van de stix-input, in deze volgorde.

    Attributes
    ----------
    location : str | None
        De DamLive locatie.
    timestamp : datetime | None
        Het tijdstip van de DamLive berekening, zonder tijdzone, zoals in de naam.
    step : int | None
        De stap van de DamLive berekening.
    calculation_model : str | None
        Het rekenmodel, Bishop of UpliftVan.
    """

    # DamLive names its results
    # Dik(<dike>)_Loc(<location>)_Stp(<step>)_Mdl(<model>)_<yyyy-mm-ddTHH_MM_SS>_Pro(<profile>)_result.stix
    # No type annotation: an annotated class attribute would become a dataclass field.
    _NAME = re.compile(
        r"""
        _Loc\((?P<location>.+?)\)                              # _Loc(<location>)
        _Stp\((?P<step>\d+)\)                                  # _Stp(<step>)
        _Mdl\((?P<model>[^)]+)\)                               # _Mdl(<model>)
        _(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}_\d{2}_\d{2})    # _<yyyy-mm-ddTHH_MM_SS>
        _Pro\(                                                 # _Pro(<profile>)...
        """,
        re.VERBOSE,
    )

    location: str | None = None
    timestamp: datetime | None = None
    step: int | None = None
    calculation_model: str | None = None

    @classmethod
    def from_name(cls, name: str) -> "DamLiveMetadata":
        """Locatie, tijdstip, stap en rekenmodel uit de naam van een DamLive resultaat.

        Parameters
        ----------
        name : str
            Naam van het bestand, zoals `stix_name`. Alleen het deel na de laatste `/`
            wordt gelezen, zodat mapnamen niet meetellen.

        Returns
        -------
        DamLiveMetadata
            De gegevens uit de naam; alles None voor namen die de DamLive naamgeving
            niet volgen.

        Raises
        ------
        ValueError
            Als de naam een onmogelijk tijdstip bevat; de melding noemt het bestand.
        """
        match = cls._NAME.search(name.rsplit("/", 1)[-1])
        if not match:
            return cls()
        try:
            timestamp = datetime.strptime(match["timestamp"], "%Y-%m-%dT%H_%M_%S")
        except ValueError as e:
            raise ValueError(f"Onmogelijk tijdstip in DamLive naam: {name}\n{e}") from e
        return cls(
            location=match["location"],
            timestamp=timestamp,
            step=int(match["step"]),
            calculation_model=match["model"],
        )


def input_damlive_stix(input_config: dict) -> pd.DataFrame:
    """Lees een `.stix` bestand, of alle DamLive resultaten in een map, als bytes.

    Parameters
    ----------
    input_config : dict
        DataAdapter-configuratie met `abs_path` naar een `.stix` bestand of naar een
        map. In een map worden alle `*_result.stix` bestanden gezocht, ook in
        submappen, zodat de `<project>.Calc` map van DamLive direct werkt.

    Returns
    -------
    pd.DataFrame
        Eén rij per `.stix` bestand, met de kolommen:

        - `stix_name`: het pad relatief aan de map, zonder extensie. Voor één
          bestand de bestandsnaam zonder extensie.
        - `stix_path`: het absolute pad.
        - `content`: de inhoud van het bestand (`bytes`).
        - `location`: de DamLive locatie.
        - `timestamp`: het tijdstip van de DamLive berekening, zonder tijdzone,
          zoals in de naam.
        - `step`: de stap van de DamLive berekening (geheel getal).
        - `calculation_model`: het rekenmodel, Bishop of UpliftVan.

        De laatste vier komen uit de DamLive naamgeving (zie
        `DamLiveMetadata.from_name`) en zijn leeg voor bestanden die die naamgeving
        niet volgen.

    Raises
    ------
    UserWarning
        Als het pad niet bestaat of de map geen `*_result.stix` bestanden bevat.

    Notes
    -----
    Het bestand wordt niet uitgepakt of gecontroleerd; dat doen `DamLiveStixToTables`
    en `DamLiveStixToTablesMultiple`. Een DamLive naam met een onmogelijk tijdstip
    geeft een `ValueError` (zie `DamLiveMetadata.from_name`).
    """
    # `abs_path` is relative to the working directory when `rootdir` is relative;
    # resolve it so `stix_path` names the file wherever it is used
    path = Path(input_config["abs_path"]).resolve()
    if path.is_file():
        root = path.parent
        paths = [path]
    elif path.is_dir():
        root = path
        paths = sorted(path.rglob("*_result.stix"))
        if not paths:
            raise UserWarning(f"Geen `*_result.stix` bestanden gevonden in map: {path}")
    else:
        raise UserWarning(f"Stix-bestand of -map bestaat niet: {path}")

    files = []
    for stix in paths:
        name = stix.relative_to(root).with_suffix("").as_posix()
        files.append(
            {
                "stix_name": name,
                "stix_path": str(stix),
                "content": stix.read_bytes(),
                **asdict(DamLiveMetadata.from_name(name)),
            }
        )

    # Set the types: pandas would make `step` a float as soon as one file has no
    # step, and `timestamp` a plain object column when no file has a time.
    df = pd.DataFrame(files)
    df = df.astype({"step": "Int64", "timestamp": "datetime64[ns]"})

    return df
