import warnings
from toolbox_continu_inzicht.base.adapters.input.csv import *  # noqa: F403
from toolbox_continu_inzicht.base.adapters.input.python import *  # noqa: F403
from toolbox_continu_inzicht.base.adapters.input.xml import *  # noqa: F403

# t
try:
    from toolbox_continu_inzicht.base.adapters.input.netcdf import *  # noqa: F403
except ImportError as e:
    warnings.warn(f"{e}.\n Some features may not be available.")

try:
    from toolbox_continu_inzicht.base.adapters.input.continu_inzicht_postgresql import *  # noqa: F403
    from toolbox_continu_inzicht.base.adapters.input.postgresql import *  # noqa: F403
    from toolbox_continu_inzicht.base.adapters.input.shape import *  # noqa: F403
except ImportError as e:
    warnings.warn(f"{e}.\n Some features may not be available.")

try:
    from toolbox_continu_inzicht.base.adapters.input.excel import *  # noqa: F403
except ImportError as e:
    warnings.warn(f"{e}.\n Some features may not be available.")

try:
    from toolbox_continu_inzicht.base.adapters.input.pastas_models import *  # noqa: F403
except ImportError as e:
    warnings.warn(f"{e}.\n Some features may not be available.")

try:
    from toolbox_continu_inzicht.base.adapters.input.flood_risk import *  # noqa: F403
except ImportError as e:
    warnings.warn(f"{e}.\n Some features may not be available.")

try:
    from toolbox_continu_inzicht.base.adapters.input.wavedata import *  # noqa: F403
except ImportError as e:
    warnings.warn(f"{e}.\n Some features may not be available.")


def input_damlive_stix(input_config: dict):
    """
    Leest een input van type `damlive_stix`, zie `dam_live.stix.input_damlive_stix`.

    De echte adapter heeft d-geolib nodig. Door hem pas bij aanroep te importeren
    werkt het importeren van de toolbox ook zonder de `dam_live` extra.

    Parameters
    ----------
    input_config : dict
        Configuratie van de input.

    Returns
    -------
    StixCollection
        De ingelezen `.stix` bestanden.
    """
    from toolbox_continu_inzicht.base.adapters.input.dam_live.stix import (
        input_damlive_stix as read_stix,
    )

    return read_stix(input_config)
