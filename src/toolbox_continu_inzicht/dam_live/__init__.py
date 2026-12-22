from typing import TYPE_CHECKING

from toolbox_continu_inzicht.dam_live.update_dam_live import UpdateDamLive

if TYPE_CHECKING:
    # for type checkers and editors only; at runtime __getattr__ loads them
    from toolbox_continu_inzicht.dam_live.stix_to_tables import (
        DamLiveStixToTables,
        DamLiveStixToTablesMultiple,
    )

__all__ = ["DamLiveStixToTables", "DamLiveStixToTablesMultiple", "UpdateDamLive"]


def __getattr__(name: str):
    # Pydantic needs GEOLib's types when it builds StixFile. Resolve the STIX
    # exports on demand so UpdateDamLive can be imported with the base installation.
    # UpdateDamLive is imported above, so only the STIX exports get here.
    if name in __all__:
        from toolbox_continu_inzicht.dam_live import stix_to_tables

        return getattr(stix_to_tables, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
