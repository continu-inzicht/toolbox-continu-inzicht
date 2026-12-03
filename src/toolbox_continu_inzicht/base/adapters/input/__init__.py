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
    """Load the STIX adapter when a DamLive STIX input is requested."""
    from toolbox_continu_inzicht.base.adapters.input.dam_live.stix import (
        input_damlive_stix as read_stix,
    )

    return read_stix(input_config)
