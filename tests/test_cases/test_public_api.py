import deker

from deker import Scale


def test_scale_is_exported_by_star_import():
    """Scale is public API (DimensionSchema(scale=...)), so it is in deker.__all__ (#77)."""
    namespace: dict = {}
    exec("from deker import *", namespace)

    assert "Scale" in deker.__all__
    assert namespace["Scale"] is Scale
