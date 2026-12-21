from typing import Any

import pytest

from deker.config import DekerConfig

uri: str
workers: int
write_lock_timeout: int
write_lock_check_interval: int
memory_limit: int
loglevel: str = "DEBUG"

# non configurable default attributes
collections_directory: str = "collections"
array_data_directory: str = "array_data"
varray_data_directory: str = "varray_data"
array_symlinks_directory: str = "array_symlinks"
varray_symlinks_directory: str = "varray_symlinks"


@pytest.mark.parametrize(
    "params,exception",
    (
        (
            {
                "workers": 1,
                "write_lock_timeout": 2,
                "write_lock_check_interval": 1,
                "memory_limit": 1,
            },
            TypeError,
        ),
        (
            {
                "uri": "",
                "workers": 1,
                "write_lock_timeout": 2,
                "write_lock_check_interval": 1,
                "memory_limit": 1,
            },
            None,
        ),
        (
            {
                "uri": 34,
                "workers": 1,
                "write_lock_timeout": 2,
                "write_lock_check_interval": 1,
                "memory_limit": 1,
            },
            ValueError,
        ),
    ),
)
def test_config_without_env(params: dict, exception: Exception):
    if exception:
        with pytest.raises(exception) as e:  # type: ignore
            DekerConfig(**params)
    else:
        config = DekerConfig(**params)
        assert config
        for key in params:
            assert params[key] == getattr(config, key)


REQUIRED_PARAMS = {
    "uri": "",
    "workers": 1,
    "write_lock_timeout": 2,
    "write_lock_check_interval": 1,
    "memory_limit": 1,
}

NOT_BOOLEAN = [
    pytest.param(None, id="None"),
    pytest.param(0, id="0"),
    pytest.param(1, id="1"),
    pytest.param(1.0, id="1.0"),
    pytest.param("False", id="string False"),
    pytest.param("", id="empty string"),
    pytest.param([], id="empty list"),
]


def test_config_auto_reclaim_space_is_on_by_default():
    """Tests that the automatic removal of empty data is on if nothing is said about it."""
    config = DekerConfig(**REQUIRED_PARAMS)
    assert config.auto_reclaim_space is True


@pytest.mark.parametrize("value", [True, False])
def test_config_takes_auto_reclaim_space(value: bool):
    """Tests that the config keeps the given setting of the automatic removal of empty data.

    :param value: the setting
    """
    config = DekerConfig(**REQUIRED_PARAMS, auto_reclaim_space=value)
    assert config.auto_reclaim_space is value
    assert config.as_dict["auto_reclaim_space"] is value


@pytest.mark.parametrize("value", NOT_BOOLEAN)
def test_config_refuses_auto_reclaim_space_of_wrong_type(value: Any):
    """Tests that the config refuses a setting of the automatic removal of empty data that is not boolean.

    :param value: the setting
    """
    with pytest.raises(ValueError, match="'auto_reclaim_space' setting has wrong type"):
        DekerConfig(**REQUIRED_PARAMS, auto_reclaim_space=value)


if __name__ == "__main__":
    pytest.main(["--random-order"], ["pytest_random_order"])
