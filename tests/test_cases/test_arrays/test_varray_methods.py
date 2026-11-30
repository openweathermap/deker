import gc
import os
import string
import sys

from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import shuffle
from typing import Any

import deker_local_adapters.mixin
import numpy as np
import pytest

from cantok import AbstractToken, SimpleToken
from deker_local_adapters import HDF5StorageAdapter, LocalArrayAdapter, LocalVArrayAdapter
from deker_local_adapters.factory import AdaptersFactory
from deker_tools.cancel import cancellation_scope
from deker_tools.typings import Sentinel
from numpy import ndarray
from pytest_mock import MockerFixture

from tests.parameters.array_params import attributes_validation_params
from tests.parameters.index_exp_params import (
    deker_index_error_params,
    invalid_index_params,
    invalid_step_index_exp_params,
    valid_index_exp_params,
)
from tests.parameters.uri import embedded_uri

from deker.arrays import VArray
from deker.client import Client
from deker.collection import Collection
from deker.dimensions import TimeDimension
from deker.errors import (
    DekerCancelledError,
    DekerCollectionNotExistsError,
    DekerIndexError,
    DekerInstanceNotExistsError,
    DekerMemoryError,
    DekerValidationError,
)
from deker.schemas import DimensionSchema, TimeDimensionSchema, VArraySchema
from deker.tools import get_paths
from deker.tools.schema import create_dimensions
from deker.types import ArrayMeta
from deker.types.private.typings import FancySlice, Slice
from deker.types.public.classes import Scale


class TestVArrayMethods:
    @pytest.mark.parametrize("varray_init_params", attributes_validation_params())
    def test_varray_raises_on_validate_attributes(
        self,
        varray_init_params: dict,
        factory: AdaptersFactory,
        varray_collection_with_attributes: Collection,
    ):
        """Tests attributes validation on VArray creation.

        :param varray_init_params: parameters for Array creation
        :param factory: fixture
        :param varray_collection_with_attributes: fixture
        """

        varray_init_params["adapter"] = factory.get_varray_adapter(
            varray_collection_with_attributes.path, storage_adapter=HDF5StorageAdapter
        )
        varray_init_params["array_adapter"] = factory.get_array_adapter(
            varray_collection_with_attributes.path,
            HDF5StorageAdapter,
            varray_collection_with_attributes.options,
        )
        varray_init_params["collection"] = varray_collection_with_attributes
        with pytest.raises(DekerValidationError):  # type: ignore[call-overload]
            VArray(**varray_init_params)

    def test_array_init(
        self,
        factory: AdaptersFactory,
        varray_collection_with_attributes: Collection,
    ):
        adapter = factory.get_varray_adapter(varray_collection_with_attributes.path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(
            varray_collection_with_attributes.path,
            HDF5StorageAdapter,
            varray_collection_with_attributes.options,
        )
        assert VArray(
            varray_collection_with_attributes,
            adapter,
            array_adapter,
            primary_attributes={"primary_attribute": 3},
            custom_attributes={
                "custom_attribute": 0.5,
                "time_attr_name": datetime.now(timezone.utc),
            },
        )

    @pytest.mark.parametrize(
        "varray_collection",
        [
            None,
            True,
            False,
            0,
            1,
            -1,
            0.1,
            -0.1,
            complex(0000000000.1),
            complex(-0000000000.1),
            "",
            " ",
            "         ",
            string.whitespace,
            string.printable,
            "a",
            [],
            ["a"],
            tuple(),
            tuple(
                "a",
            ),
            set(),
            {"a"},
            dict(),
            dict(collection="a"),
        ],
    )
    def test_array_init_fails(
        self,
        factory: AdaptersFactory,
        varray_collection: Any,
    ):
        mock_path = Path(".")
        adapter = factory.get_varray_adapter(mock_path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(mock_path, storage_adapter=HDF5StorageAdapter)
        with pytest.raises(AttributeError):
            assert VArray(
                varray_collection,
                adapter,
                array_adapter,
                primary_attributes={"primary_attribute": 3},
                custom_attributes={
                    "custom_attribute": 0.5,
                    "time_attr_name": datetime.now(timezone.utc),
                },
            )

    def test_varray_shapes_and_vgrid(
        self,
        factory: AdaptersFactory,
        varray_collection_with_attributes: Collection,
    ):
        adapter = factory.get_varray_adapter(varray_collection_with_attributes.path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(
            varray_collection_with_attributes.path,
            HDF5StorageAdapter,
            varray_collection_with_attributes.options,
        )
        array = VArray(
            varray_collection_with_attributes,
            adapter,
            array_adapter,
            primary_attributes={"primary_attribute": 3},
            custom_attributes={
                "custom_attribute": 0.5,
                "time_attr_name": datetime.now(timezone.utc),
            },
        )
        assert isinstance(array.shape, tuple)
        assert array.shape == tuple([dim.size for dim in varray_collection_with_attributes.varray_schema.dimensions])
        assert array.shape == varray_collection_with_attributes.varray_schema.shape
        assert isinstance(array.named_shape, tuple)
        assert array.named_shape == tuple(
            (dim.name, dim.size) for dim in varray_collection_with_attributes.varray_schema.dimensions
        )
        assert array.vgrid == varray_collection_with_attributes.varray_schema.vgrid
        assert isinstance(array.vgrid, tuple)

        assert array.arrays_shape == tuple(np.asarray(array.shape) // np.asarray(array.vgrid))
        assert isinstance(array.arrays_shape, tuple)

    def test_varray_collection_property(
        self,
        factory: AdaptersFactory,
        varray_collection_with_attributes: Collection,
    ):
        adapter = factory.get_varray_adapter(varray_collection_with_attributes.path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(
            varray_collection_with_attributes.path,
            HDF5StorageAdapter,
            varray_collection_with_attributes.options,
        )
        array = VArray(
            varray_collection_with_attributes,
            adapter,
            array_adapter,
            primary_attributes={"primary_attribute": 3},
            custom_attributes={
                "custom_attribute": 0.5,
                "time_attr_name": datetime.now(timezone.utc),
            },
        )
        assert isinstance(array.collection, str)
        assert array.collection == varray_collection_with_attributes.name

    def test_delete_varray(self, root_path, inserted_varray: VArray, factory):
        """Tests array delete method.

        :param root_path: temporary array_collection root path
        :param inserted_varray: VArray object
        """
        collection = inserted_varray._VArray__collection
        adapter = factory.get_varray_adapter(collection.path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(collection.path, HDF5StorageAdapter, collection.options)
        paths = get_paths(
            inserted_varray,
            root_path / adapter.ctx.config.collections_directory / inserted_varray.collection,
        )
        filename = paths.main / (inserted_varray.id + adapter.file_ext)
        assert filename.exists()
        inserted_varray.delete()
        assert not os.path.exists(filename)
        assert not (paths.symlink / inserted_varray.id).exists()
        assert not (paths.main / inserted_varray.id).exists()
        assert not paths.main.exists()
        assert not (
            inserted_varray._VArray__collection.path  # type: ignore[attr-defined]
            / array_adapter.data_dir
            / inserted_varray.id
        ).exists()
        # the symlinks of the Arrays live under the VArray id; the collection is shared with other tests
        assert not (
            inserted_varray._VArray__collection.path  # type: ignore[attr-defined]
            / array_adapter.symlinks_dir
            / inserted_varray.id
        ).exists()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_update_varray(self, inserted_varray: VArray, array_data: np.ndarray, index_exp):
        """Tests VArray update method.

        :param inserted_varray: VArray object
        :param array_data: Data to update array with
        """
        old_data = inserted_varray[:].read()
        assert (old_data == array_data).all()
        len_items = len(old_data.flatten())

        update = np.asarray(range(len_items, len_items + 1000), dtype=inserted_varray.dtype)
        update = update.reshape(inserted_varray.shape)
        update = update[index_exp]

        vsubset = inserted_varray[index_exp]
        vsubset.update(update)
        data = inserted_varray[index_exp].read()
        assert (data == update).all()

    def test_dimensions_are_built_once(self, inserted_varray_with_attributes: VArray):
        """The dimensions of an array are built on the first access and then reused."""
        first = inserted_varray_with_attributes.dimensions
        assert inserted_varray_with_attributes.dimensions is first
        fresh = create_dimensions(
            inserted_varray_with_attributes.schema.dimensions,
            {**inserted_varray_with_attributes.primary_attributes, **inserted_varray_with_attributes.custom_attributes},
        )
        assert [d.as_dict for d in first] == [d.as_dict for d in fresh]

    def test_dimensions_are_rebuilt_after_an_update_of_the_custom_attributes(
        self, inserted_varray_with_attributes: VArray
    ):
        """A time dimension starting at a custom attribute follows the attribute after an update."""
        before = inserted_varray_with_attributes.dimensions
        new_start = datetime(2030, 1, 1, tzinfo=timezone.utc)
        inserted_varray_with_attributes.update_custom_attributes({"time_attr_name": new_start})
        after = inserted_varray_with_attributes.dimensions
        assert after is not before
        assert [d.start_value for d in after if isinstance(d, TimeDimension)] == [new_start]
        assert [d.start_value for d in before if isinstance(d, TimeDimension)] != [new_start]

    def test_update_custom_attributes(self, inserted_varray_with_attributes: VArray):
        """Tests array update method.

        :param inserted_varray_with_attributes: VArray object
        """
        new_custom_attributes = {
            "custom_attribute": 0.6,
            "time_attr_name": datetime.now(timezone.utc),
        }

        assert inserted_varray_with_attributes.custom_attributes != new_custom_attributes
        inserted_varray_with_attributes.update_custom_attributes(new_custom_attributes)
        assert inserted_varray_with_attributes.custom_attributes == new_custom_attributes
        meta = inserted_varray_with_attributes.read_meta()
        meta_time = datetime.fromisoformat(meta["custom_attributes"]["time_attr_name"])
        assert (
            meta_time
            == inserted_varray_with_attributes.custom_attributes["time_attr_name"]
            == new_custom_attributes["time_attr_name"]
        )
        for d in inserted_varray_with_attributes.dimensions:
            if isinstance(d, TimeDimension):
                assert d.start_value == new_custom_attributes["time_attr_name"]

    @pytest.mark.parametrize(
        "new_custom_attributes",
        [
            {},
            {"custom_attribute": "0.6", "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": "", "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": " ", "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": "       ", "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": "abc", "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": list(), "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": tuple(), "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": set(), "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": dict(), "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": [0], "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": (0,), "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": {0}, "time_attr_name": datetime.now(timezone.utc)},
            {"custom_attribute": {0: 0}, "time_attr_name": datetime.now(timezone.utc)},
            {
                "custom_attribute": datetime.now(timezone.utc),
                "time_attr_name": datetime.now(timezone.utc),
            },
            {"custom_attribute": 0.6, "time_attr_name": datetime.now(timezone.utc).isoformat()},
            {"custom_attribute": 0.6, "time_attr_name": timezone.utc},
            {"custom_attribute": 0.6, "time_attr_name": ""},
            {"custom_attribute": 0.6, "time_attr_name": " "},
            {"custom_attribute": 0.6, "time_attr_name": "       "},
            {"custom_attribute": 0.6, "time_attr_name": "abc"},
            {"custom_attribute": 0.6, "time_attr_name": list()},
            {"custom_attribute": 0.6, "time_attr_name": tuple()},
            {"custom_attribute": 0.6, "time_attr_name": set()},
            {"custom_attribute": 0.6, "time_attr_name": dict()},
            {"custom_attribute": 0.6, "time_attr_name": [0]},
            {"custom_attribute": 0.6, "time_attr_name": (0,)},
            {"custom_attribute": 0.6, "time_attr_name": {0}},
            {"custom_attribute": 0.6, "time_attr_name": {0: 0}},
        ],
    )
    def test_varray_update_custom_attributes_fail(
        self, inserted_varray_with_attributes: VArray, new_custom_attributes: dict
    ):
        """Tests VArray update method.

        :param inserted_varray_with_attributes: VArray object
        :param new_custom_attributes: Data to update array custom attributes
        """
        with pytest.raises(DekerValidationError):  # type: ignore[call-overload]
            inserted_varray_with_attributes.update_custom_attributes(new_custom_attributes)

    @pytest.mark.parametrize(
        ("new_custom_attributes", "message"),
        [
            pytest.param(
                {"zzz": 1},
                "Setting additional attributes not listed in schema is not allowed. Invalid attributes: ['zzz']",
                id="unknown",
            ),
            pytest.param(
                {"zzz": 1, "custom_attribute": 0.7},
                "Setting additional attributes not listed in schema is not allowed. Invalid attributes: ['zzz']",
                id="unknown_and_custom",
            ),
            pytest.param(
                {"primary_attribute": 5},
                "Key and custom attributes shall not have same names; invalid names: {'primary_attribute'}",
                id="primary",
            ),
            pytest.param(
                {"primary_attribute": 5, "custom_attribute": 0.7},
                "Key and custom attributes shall not have same names; invalid names: {'primary_attribute'}",
                id="primary_and_custom",
            ),
        ],
    )
    def test_varray_update_custom_attributes_with_a_name_out_of_the_custom_ones_fails(
        self,
        varray_collection_with_attributes: Collection,
        inserted_varray_with_attributes: VArray,
        new_custom_attributes: dict,
        message: str,
    ):
        """An update with a name that is not a custom attribute of the schema changes nothing.

        A primary name fails as a name both primary and custom: the update checks the given attributes as the custom
        ones against the primary attributes of the VArray.
        """
        before = dict(inserted_varray_with_attributes.custom_attributes)
        with pytest.raises(DekerValidationError) as error:
            # a copy: the parameters are shared by the runs
            inserted_varray_with_attributes.update_custom_attributes(dict(new_custom_attributes))
        assert str(error.value) == message
        assert inserted_varray_with_attributes.custom_attributes == before
        assert inserted_varray_with_attributes.primary_attributes == {"primary_attribute": 3}
        stored = varray_collection_with_attributes.filter({"primary_attribute": 3}).last()
        assert stored is not None
        assert stored.id == inserted_varray_with_attributes.id
        assert stored.primary_attributes == {"primary_attribute": 3}
        assert stored.custom_attributes == before

    @pytest.mark.parametrize(
        ("new_custom_attributes", "skipped_attr"),
        [
            ({"custom_attribute": 0.7}, "time_attr_name"),
            ({"custom_attribute": None}, "time_attr_name"),
            ({"time_attr_name": datetime.now(timezone.utc)}, "custom_attribute"),
        ],
    )
    def test_varray_update_custom_attributes_update_just_passed_attrs(
        self,
        varray_collection_with_attributes: Collection,
        inserted_varray_with_attributes: VArray,
        new_custom_attributes: dict,
        skipped_attr: str,
    ):
        old_attrs = inserted_varray_with_attributes.custom_attributes
        expected = {**old_attrs, **new_custom_attributes}
        new_attr_name = list(new_custom_attributes.keys())[0]
        inserted_varray_with_attributes.update_custom_attributes(new_custom_attributes)
        assert inserted_varray_with_attributes.custom_attributes[new_attr_name] == new_custom_attributes[new_attr_name]
        assert old_attrs[skipped_attr] == inserted_varray_with_attributes.custom_attributes[skipped_attr]
        assert inserted_varray_with_attributes.custom_attributes == expected
        stored = varray_collection_with_attributes.filter({"primary_attribute": 3}).last()
        assert stored is not None
        assert stored.custom_attributes == expected

    @pytest.mark.parametrize(
        "attributes",
        [
            pytest.param({"custom_attribute": 0.7}, id="number"),
            pytest.param({"custom_attribute": None}, id="none"),
            pytest.param({"time_attr_name": datetime(2030, 1, 1, tzinfo=timezone.utc)}, id="time_start"),
            pytest.param(
                {"time_attr_name": datetime(2030, 1, 1, 3, tzinfo=timezone(timedelta(hours=3)))},
                id="time_start_out_of_utc",
            ),
        ],
    )
    def test_varray_update_custom_attributes_leaves_the_given_dictionary_as_it_is(
        self, varray_collection_with_attributes: Collection, attributes: dict
    ):
        """One dictionary updates two VArrays in turn: it stays as given, the second keeps its other attributes.

        Each VArray keeps a dictionary of its own: a change of the given one afterwards changes neither of them.
        """
        first = varray_collection_with_attributes.create(
            {"primary_attribute": 1},
            {"custom_attribute": 0.1, "time_attr_name": datetime(2020, 1, 1, tzinfo=timezone.utc)},
        )
        second = varray_collection_with_attributes.create(
            {"primary_attribute": 2},
            {"custom_attribute": 0.2, "time_attr_name": datetime(2021, 1, 1, tzinfo=timezone.utc)},
        )
        given = dict(attributes)  # the parameters are shared by the runs
        expected = {1: {**first.custom_attributes, **attributes}, 2: {**second.custom_attributes, **attributes}}
        for primary, array in ((1, first), (2, second)):
            array.update_custom_attributes(given)
            assert repr(given) == repr(attributes)
            assert array.custom_attributes is not given
            assert array.custom_attributes == expected[primary]
        given["custom_attribute"] = 9.9
        for primary, array in ((1, first), (2, second)):
            assert array.custom_attributes == expected[primary]
            # read again from the storage
            stored = varray_collection_with_attributes.filter({"primary_attribute": primary}).last()
            assert stored is not None
            assert stored.custom_attributes == expected[primary]

    @pytest.mark.parametrize(
        "attributes",
        [
            pytest.param({"zzz": 1, "custom_attribute": 0.7}, id="unknown"),
            pytest.param({"primary_attribute": 5}, id="primary"),
            pytest.param({"custom_attribute": "abc"}, id="wrong_type"),
            pytest.param({"custom_attribute": [0.7]}, id="list"),
            pytest.param({"time_attr_name": None}, id="time_start_none"),
        ],
    )
    def test_varray_refused_update_of_custom_attributes_leaves_the_given_dictionary_as_it_is(
        self, varray_collection_with_attributes: Collection, inserted_varray_with_attributes: VArray, attributes: dict
    ):
        """A refused update changes neither the given dictionary nor the VArray, in the object and in the storage."""
        given = dict(attributes)  # the parameters are shared by the runs
        before = dict(inserted_varray_with_attributes.custom_attributes)
        with pytest.raises(DekerValidationError):
            inserted_varray_with_attributes.update_custom_attributes(given)
        assert repr(given) == repr(attributes)
        assert inserted_varray_with_attributes.custom_attributes == before
        # read again from the storage
        stored = varray_collection_with_attributes.filter({"primary_attribute": 3}).last()
        assert stored is not None
        assert stored.custom_attributes == before

    @pytest.mark.parametrize("index_exp", invalid_index_params)
    def test_array_getitem_raises(self, inserted_varray: VArray, index_exp: Slice):
        """Test VArray raises IndexError on invalid slice expression (None, True, False, too many indexes).

        :param inserted_varray: Pre created VArray
        :param index_exp: slicing params list
        """
        with pytest.raises(DekerIndexError):
            assert inserted_varray[index_exp]

    @pytest.mark.parametrize(
        ("fancy_index_exp", "index_exp"),
        [
            (np.index_exp[90.0, -180.0], np.index_exp[0, 0]),
            (np.index_exp[0.0, -180.0], np.index_exp[180, 0]),
            (np.index_exp[-90.0, -180.0], np.index_exp[360, 0]),
            (np.index_exp[90.0, 0.0], np.index_exp[0, 360]),
            (np.index_exp[0.0, 0.0], np.index_exp[180, 360]),
            (np.index_exp[-90.0, 0.0], np.index_exp[360, 360]),
            (np.index_exp[90.0, 179.5], np.index_exp[0, 719]),
            (np.index_exp[0.0, 179.5], np.index_exp[180, 719]),
            (np.index_exp[-90.0, 179.5], np.index_exp[360, 719]),
            (np.index_exp[90.0, 90.0], np.index_exp[0, 540]),
            (np.index_exp[-90.0, -90.0], np.index_exp[360, 180]),
            (np.index_exp[:, -90.0], np.index_exp[:, 180]),
            (np.index_exp[-90.0, :], np.index_exp[360, :]),
            (np.index_exp[..., "j"], np.index_exp[..., 9]),  # the index after an ellipsis is for the last axis
            (np.index_exp[-90.0, ...], np.index_exp[360, ...]),
            (np.index_exp[-90.0, 180], np.index_exp[360, 180]),
            (-89.5, 359),
            (np.index_exp[90.0:0.0, -180.0:0.0], np.index_exp[0:180, 0:360]),
            (np.index_exp[0.0:-90.0, 0.0:179.5], np.index_exp[180:-1, 360:-1]),
            (np.index_exp[88.5:-1.5, -179.5:0.5], np.index_exp[3:183, 1:361]),
            (np.index_exp[1.5:-88.5, -3.5:3.5], np.index_exp[177:-4, 353:367]),
            (np.index_exp[90.0, -180.0, "a"], np.index_exp[0, 0, 0]),
            (np.index_exp[0.0, -180.0, "b"], np.index_exp[180, 0, 1]),
            (np.index_exp[-90.0, -180.0, "c"], np.index_exp[360, 0, 2]),
            (np.index_exp[90.0, 0.0, "d"], np.index_exp[0, 360, 3]),
            (np.index_exp[0.0, 0.0, "e"], np.index_exp[180, 360, 4]),
            (np.index_exp[-90.0, 0.0, "f"], np.index_exp[360, 360, 5]),
            (np.index_exp[90.0, 179.5, "g"], np.index_exp[0, 719, 6]),
            (np.index_exp[0.0, 179.5, "h"], np.index_exp[180, 719, 7]),
            (np.index_exp[-90.0, 179.5, "i"], np.index_exp[360, 719, 8]),
            (np.index_exp[90.0, 90.0, "j"], np.index_exp[0, 540, 9]),
            (np.index_exp[90.0:0.0, -180.0:0.0, "b":"j"], np.index_exp[0:180, 0:360, 1:9]),
            (np.index_exp[0.0:-90.0, 0.0:179.5, "c":"f"], np.index_exp[180:-1, 360:-1, 2:5]),
            (np.index_exp[88.5:, :0.5, :"h"], np.index_exp[3:, :361, :7]),
            (np.index_exp[:-88.5, -3.5:, "d":], np.index_exp[:-4, 353:, 3:]),
            (np.index_exp[:, :, "a":"j"], np.index_exp[:, :, 0:9]),
            (np.index_exp[:, :, "b":"j"], np.index_exp[:, :, 1:9]),
            (np.index_exp[:, :, "c":"f"], np.index_exp[:, :, 2:5]),
            (np.index_exp[:, :, :"h"], np.index_exp[:, :, :7]),
            (np.index_exp[:, :, "d":], np.index_exp[:, :, 3:]),
        ],
    )
    def test_varray_fancy_getitem_ok(self, scaled_varray: VArray, index_exp: Slice, fancy_index_exp: FancySlice):
        """Tests subset fancy creation from array __getitem__.

        :param scaled_varray: Pre created Varray
        :param index_exp: slicing params list
        :param fancy_index_exp: slicing params list
        """
        fancy_subset = scaled_varray[fancy_index_exp]
        assert fancy_subset
        subset = scaled_varray[index_exp]
        assert subset
        fancy_data = fancy_subset.read()
        data = subset.read()
        assert (fancy_data == data).all()

    @pytest.mark.parametrize(
        "scale_index_exp",
        [
            "index",
            datetime.now(),
            datetime.now(tz=timezone.utc),
            0.1,
            0.2,
            0.5000001,
            -0.0000001,
            90.5,
            -90.5,
            np.index_exp[0.2:-90.0, 0.0:179.5],
            np.index_exp[0.5:-90.5, 0.0:179.5],
            np.index_exp[0.5:-90.0, 0.1:179.5],
            np.index_exp[0.5:-90.0, 0.0:180.0],
            np.index_exp[0.5:-90.0, 0.0:179.999999999999999],
            np.index_exp[0.0:-90.0:1.5],
            np.index_exp[0.0:-90.0:-1],
            np.index_exp[0.0:-90.0, 0.0:179.5:-1],
            np.index_exp[:, :, "а"],  # cyrillic
            np.index_exp[:, :, "aa"],
            np.index_exp[:, :, " a"],
            np.index_exp[:, :, "a "],
            np.index_exp[:, :, " a "],
            np.index_exp[:, :, "a":"z"],
            np.index_exp[:, :, 0.1],
            np.index_exp[:, :, -0.1],
        ],
    )
    def test_varray_scale_getitem_raises(self, scaled_varray: VArray, scale_index_exp: FancySlice):
        """Tests subset raises errors from array __getitem__.

        :param scaled_varray: Pre created Varray
        :param scale_index_exp: slicing params list
        """
        with pytest.raises(DekerIndexError):
            scaled_varray[scale_index_exp]

    @pytest.mark.parametrize(
        ("fancy_index_exp", "index_exp"),
        [
            (np.index_exp[datetime(2023, 1, 1), datetime(2023, 1, 1)], np.index_exp[0, 0]),
            (np.index_exp[datetime(2023, 1, 15), datetime(2023, 1, 1, 12)], np.index_exp[14, 12]),
            (np.index_exp[datetime(2023, 1, 31), datetime(2023, 1, 1, 23)], np.index_exp[-1, -1]),
            (
                np.index_exp[
                    datetime(2023, 1, 2) : datetime(2023, 1, 30),
                    datetime(2023, 1, 1, 4) : datetime(2023, 1, 1, 23),
                ],
                np.index_exp[1:29, 4:23],
            ),
            (
                np.index_exp[: datetime(2023, 1, 15), datetime(2023, 1, 1, 12) :],
                np.index_exp[:14, 12:],
            ),
            (
                np.index_exp[datetime(2023, 1, 10) :, : datetime(2023, 1, 1, 4)],
                np.index_exp[9:, :4],
            ),
            (
                np.index_exp[datetime(2023, 1, 1).isoformat(), datetime(2023, 1, 1).isoformat()],
                np.index_exp[0, 0],
            ),
            (
                np.index_exp[datetime(2023, 1, 15).isoformat(), datetime(2023, 1, 1, 12).isoformat()],
                np.index_exp[14, 12],
            ),
            (
                np.index_exp[datetime(2023, 1, 31).isoformat(), datetime(2023, 1, 1, 23).isoformat()],
                np.index_exp[-1, -1],
            ),
            (
                np.index_exp[
                    datetime(2023, 1, 2).isoformat() : datetime(2023, 1, 30).isoformat(),
                    datetime(2023, 1, 1, 4).isoformat() : datetime(2023, 1, 1, 23).isoformat(),
                ],
                np.index_exp[1:29, 4:23],
            ),
            (
                np.index_exp[: datetime(2023, 1, 15).isoformat(), datetime(2023, 1, 1, 12).isoformat() :],
                np.index_exp[:14, 12:],
            ),
            (
                np.index_exp[datetime(2023, 1, 10).isoformat() :, : datetime(2023, 1, 1, 4).isoformat()],
                np.index_exp[9:, :4],
            ),
            (
                np.index_exp[
                    datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp(),
                    datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp(),
                ],
                np.index_exp[0, 0],
            ),
            (
                np.index_exp[
                    datetime(2023, 1, 15, tzinfo=timezone.utc).timestamp(),
                    datetime(2023, 1, 1, 12, tzinfo=timezone.utc).timestamp(),
                ],
                np.index_exp[14, 12],
            ),
            (
                np.index_exp[
                    datetime(2023, 1, 31, tzinfo=timezone.utc).timestamp(),
                    datetime(2023, 1, 1, 23, tzinfo=timezone.utc).timestamp(),
                ],
                np.index_exp[-1, -1],
            ),
            (
                np.index_exp[
                    datetime(2023, 1, 2, tzinfo=timezone.utc).timestamp() : datetime(
                        2023, 1, 30, tzinfo=timezone.utc
                    ).timestamp(),
                    datetime(2023, 1, 1, 4, tzinfo=timezone.utc).timestamp() : datetime(
                        2023, 1, 1, 23, tzinfo=timezone.utc
                    ).timestamp(),
                ],
                np.index_exp[1:29, 4:23],
            ),
            (
                np.index_exp[
                    : datetime(2023, 1, 15, tzinfo=timezone.utc).timestamp(),
                    datetime(2023, 1, 1, 12, tzinfo=timezone.utc).timestamp() :,
                ],
                np.index_exp[:14, 12:],
            ),
            (
                np.index_exp[
                    datetime(2023, 1, 10, tzinfo=timezone.utc).timestamp() :,
                    : datetime(2023, 1, 1, 4, tzinfo=timezone.utc).timestamp(),
                ],
                np.index_exp[9:, :4],
            ),
        ],
    )
    def test_timed_varray_fancy_getitem_ok(self, timed_varray: VArray, index_exp: Slice, fancy_index_exp: FancySlice):
        """Tests subset fancy creation from varray __getitem__.

        :param timed_varray: Pre created varray
        :param index_exp: slicing params list
        :param fancy_index_exp: slicing params list
        """
        fancy_subset = timed_varray[fancy_index_exp]
        assert fancy_subset
        subset = timed_varray[index_exp]
        assert subset
        fancy_data = fancy_subset.read()
        data = subset.read()
        assert (fancy_data == data).all()

    @pytest.mark.parametrize(
        "scale_index_exp",
        [
            "index",
            datetime.now(),
            datetime.now(tz=timezone.utc),
            0.1,
            0.2,
            0.5000001,
            -0.0000001,
            90.5,
            -90.5,
            np.index_exp[0.2:-90.0, 0.0:179.5],
            np.index_exp[0.5:-90.5, 0.0:179.5],
            np.index_exp[0.5:-90.0, 0.1:179.5],
            np.index_exp[0.5:-90.0, 0.0:180.0],
            np.index_exp[0.5:-90.0, 0.0:179.999999999999999],
            np.index_exp[0.0:-90.0:1.5],
            np.index_exp[0.0:-90.0:-1],
            np.index_exp[0.0:-90.0, 0.0:179.5:-1],
            np.index_exp[0.0:-90.0, 0.0:179.5:2],
            np.index_exp[:, "а"],
            np.index_exp[:, "aa"],
            np.index_exp[:, " a"],
            np.index_exp[:, "a "],
            np.index_exp[:, " a "],
            np.index_exp[:, "a":"z"],
            np.index_exp[:, 0.1],
            np.index_exp[:, -0.1],
            np.index_exp[datetime(2023, 1, 1) : datetime(2023, 1, 2).isoformat()],
            np.index_exp[datetime(2023, 1, 1).isoformat() : datetime(2023, 1, 2, tzinfo=timezone.utc).timestamp()],
            np.index_exp[datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp() : datetime(2023, 1, 2)],
            np.index_exp[
                datetime(2023, 1, 1, tzinfo=timezone(timedelta(hours=2))).timestamp(),
                datetime(2023, 1, 1, tzinfo=timezone(timedelta(hours=2))).timestamp(),
            ],
            np.index_exp[
                datetime(2023, 1, 15, tzinfo=timezone(timedelta(hours=2))).timestamp(),
                datetime(2023, 1, 1, 12, tzinfo=timezone(timedelta(hours=2))).timestamp(),
            ],
            np.index_exp[
                datetime(2023, 1, 31, tzinfo=timezone(timedelta(hours=2))).timestamp(),
                datetime(2023, 1, 1, 23, tzinfo=timezone(timedelta(hours=2))).timestamp(),
            ],
            np.index_exp[
                int(datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp()),
                int(datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp()),
            ],
            np.index_exp[
                int(datetime(2023, 1, 15, tzinfo=timezone.utc).timestamp()),
                int(datetime(2023, 1, 1, 12, tzinfo=timezone.utc).timestamp()),
            ],
            np.index_exp[
                int(datetime(2023, 1, 31, tzinfo=timezone.utc).timestamp()),
                int(datetime(2023, 1, 1, 23, tzinfo=timezone.utc).timestamp()),
            ],
            np.index_exp[datetime(2023, 1, 1) :: timedelta(hours=36)],  # not a multiple of the step of one day
            np.index_exp[datetime(2023, 1, 1) :: timedelta(0)],
            np.index_exp[datetime(2023, 1, 1) :: 1.0],
            np.index_exp[timedelta(days=1) :: 2],
            np.index_exp[: timedelta(days=1) : 2],
        ],
    )
    def test_varray_time_getitem_raises(self, timed_varray: VArray, scale_index_exp: FancySlice):
        """Tests subset raises errors from array __getitem__.

        :param timed_varray: Pre created Varray
        :param scale_index_exp: slicing params list
        """
        with pytest.raises(DekerIndexError):
            timed_varray[scale_index_exp]

    def test_varray_getitem_raises_memory_error(self, client, root_path):
        """Test array raise DekerMemoryError on too big slice expression and too low memory limit."""
        schema = VArraySchema(
            dimensions=[
                DimensionSchema(name="x", size=1000000),
                DimensionSchema(name="y", size=1000000),
            ],
            dtype=float,
            vgrid=(10000, 10000),
        )
        col_name = "memory_excess"
        with Client(embedded_uri(root_path), memory_limit=100, loglevel="CRITICAL") as extra_client:
            big_collection = client.create_collection(col_name, schema)
            big_collection.create()

            collection = extra_client.get_collection(col_name)
            try:
                with pytest.raises(DekerMemoryError):
                    for array in collection:
                        assert array[:10000, :10000]
            finally:
                collection.delete()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_varray_getitem_ok(self, inserted_varray: VArray, array_data: ndarray, index_exp: Slice):
        """Tests subset creation from array __getitem__.

        :param inserted_varray: Pre created VArray
        :param array_data: Data of array
        :param index_exp: slicing params list
        """
        subset = inserted_varray[index_exp]
        assert subset
        data = subset.read()
        assert (data == array_data[index_exp]).all()

    def test_varray_as_dict(self, varray: VArray):
        array_dict = {
            "id": varray.id,
            "collection": varray.collection,
            "dimensions": tuple(dim.as_dict for dim in varray.dimensions),
            "shape": varray.shape,
            "named_shape": varray.named_shape,
            "primary_attributes": varray.primary_attributes,
            "custom_attributes": varray.custom_attributes,
            "vgrid": varray.vgrid,
        }
        assert varray.as_dict == array_dict

    @pytest.mark.parametrize(
        "id_",
        [
            True,
            False,
            1,
            -1,
            0.1,
            -0.1,
            complex(0000000000.1),
            complex(-0000000000.1),
            "",
            " ",
            "         ",
            string.whitespace,
            string.printable,
            "a",
            [],
            ["a"],
            tuple(),
            tuple(
                "a",
            ),
            set(),
            {"a"},
            dict(),
            dict(collection="a"),
            "c9b83915",
            "c9b83915-95e7-bf4a-65a7cf806edf",
            "c9b83915-95e7-5b8e-bf4a-bf4a-65a7cf806edf",
            "c9b83915:95e7:5b8e:bf4a:65a7cf806edf",
        ],
    )
    def test_array_raises_on_invalid_id(
        self,
        varray_collection: Collection,
        factory,
        id_: Any,
    ):
        varray_adapter = factory.get_varray_adapter(varray_collection.path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(varray_collection.path, HDF5StorageAdapter, varray_collection.options)
        with pytest.raises(DekerValidationError):
            assert VArray(varray_collection, varray_adapter, array_adapter, id_=id_)

    @pytest.mark.parametrize(
        "kwargs",
        [
            pytest.param({"id_": "not-a-uuid"}, id="invalid-id"),
            pytest.param({"primary_attributes": "not-a-dict"}, id="invalid-primary-attributes"),
            pytest.param({"custom_attributes": ["not-a-dict"]}, id="invalid-custom-attributes"),
        ],
    )
    def test_varray_rejected_by_validation_is_dropped_silently(self, mocker: MockerFixture, kwargs: dict):
        """Tests that a VArray rejected by the validation is destroyed without an error in its finalizer."""
        gc.collect()  # the garbage of other tests is not counted
        hook = mocker.patch.object(sys, "unraisablehook")
        with pytest.raises(DekerValidationError) as excinfo:
            VArray(None, None, None, **kwargs)  # type: ignore[arg-type]
        del excinfo
        gc.collect()
        assert [call.args[0].exc_value for call in hook.call_args_list] == []

    @pytest.mark.parametrize("id_", [Sentinel, "c9b83915-95e7-5b8e-bf4a-65a7cf806edf"])
    def test_valid_varray_is_dropped_silently(
        self,
        mocker: MockerFixture,
        varray_collection: Collection,
        factory: AdaptersFactory,
        id_: Any,
    ):
        """Tests that a valid VArray is destroyed without an error in its finalizer."""
        gc.collect()  # the garbage of other tests is not counted
        hook = mocker.patch.object(sys, "unraisablehook")
        varray_adapter = factory.get_varray_adapter(varray_collection.path, storage_adapter=HDF5StorageAdapter)
        array_adapter = factory.get_array_adapter(varray_collection.path, HDF5StorageAdapter, varray_collection.options)
        varray = VArray(varray_collection, varray_adapter, array_adapter, id_=id_)
        assert varray.id
        del varray
        gc.collect()
        assert [call.args[0].exc_value for call in hook.call_args_list] == []

    def test_varray_str(self, varray: VArray, varray_with_attributes: VArray):
        arrays = (varray, varray_with_attributes)
        for ar in arrays:
            s = f"{ar.__class__.__name__}({ar.id!r}"  # noqa: F841  # the test asserts nothing

    def test_varray_repr(self, varray: VArray, varray_with_attributes: VArray):
        arrays = (varray, varray_with_attributes)
        for ar in arrays:
            s = f"{ar.__class__.__name__}(id={ar.id!r}, collection={ar.collection!r})"
            if ar.primary_attributes:
                s = s[:-1] + f", primary_attributes={ar.primary_attributes!r})"
            if ar.custom_attributes:
                s = s[:-1] + f", custom_attributes={ar.custom_attributes!r})"
            assert repr(ar) == s

    @pytest.mark.parametrize("index_exp", invalid_step_index_exp_params)
    def test_step_validator(self, varray: VArray, index_exp):
        """Tests if a zero or a boolean step is rejected."""
        with pytest.raises(DekerIndexError):
            varray[index_exp]

    def test_create_from_meta_ordered(
        self,
        varray_collection_with_attributes: Collection,
        local_array_adapter: LocalArrayAdapter,
        local_varray_adapter: LocalVArrayAdapter,
        varray_with_attributes: VArray,
    ):
        meta: ArrayMeta = varray_with_attributes.as_dict

        primary_attribute_keys = list(meta["primary_attributes"].keys())
        shuffle(primary_attribute_keys)

        custom_attribute_keys = list(meta["custom_attributes"].keys())
        shuffle(custom_attribute_keys)

        primary_attributes, custom_attributes = {}, {}
        for key in primary_attribute_keys:
            primary_attributes[key] = meta["primary_attributes"][key]

        for key in custom_attribute_keys:
            custom_attributes[key] = meta["custom_attributes"][key]

        meta["primary_attributes"] = primary_attributes
        meta["custom_attributes"] = custom_attributes

        array = VArray._create_from_meta(
            varray_collection_with_attributes,
            meta=meta,
            array_adapter=local_array_adapter,
            varray_adapter=local_varray_adapter,
        )
        assert array.primary_attributes == varray_with_attributes.primary_attributes
        assert array.custom_attributes == varray_with_attributes.custom_attributes


# Described dimensions used by the step tests, split into Arrays along every axis
STEP_START = datetime(2024, 1, 1, tzinfo=timezone.utc)
STEP_LABELS = ["a", "b", "c", "d", "e"]


def _step_dimensions():
    """Dimensions of the varray for the step tests: time (24 x 1h), scale down (10 x -0.5), scale up (10 x 0.5), labels.

    :returns: dimension schemas
    """
    return [
        TimeDimensionSchema(name="t", size=24, start_value=STEP_START, step=timedelta(hours=1)),
        DimensionSchema(name="y", size=10, scale=Scale(start_value=90.0, step=-0.5)),
        DimensionSchema(name="x", size=10, scale=Scale(start_value=-180.0, step=0.5)),
        DimensionSchema(name="layers", size=5, labels=STEP_LABELS),
    ]


# Fancy steps of the described varray and the plain integer slices they convert to
fancy_step_params = [
    pytest.param(
        np.index_exp[STEP_START + timedelta(hours=2) : STEP_START + timedelta(hours=10) : timedelta(hours=2)],
        (slice(2, 10, 2),),
        id="time-forward-2h",
    ),
    pytest.param(
        np.index_exp[STEP_START + timedelta(hours=10) : STEP_START + timedelta(hours=2) : -timedelta(hours=2)],
        (slice(10, 2, -2),),
        id="time-backward-2h",
    ),
    pytest.param(np.index_exp[:, 89.0:86.0:-1.0], (slice(None), slice(2, 8, 2)), id="scale-down-against-the-scale"),
    pytest.param(np.index_exp[:, 86.0:89.0:1.0], (slice(None), slice(8, 2, -2)), id="scale-down-along-the-scale"),
    pytest.param(
        np.index_exp[:, :, -176.0:-179.0:-1.5], (slice(None), slice(None), slice(8, 2, -3)), id="scale-up-backward"
    ),
    pytest.param(
        np.index_exp[:, :, :, "e":"a":-1],
        (slice(None), slice(None), slice(None), slice(4, 0, -1)),
        id="labels-backward",
    ),
    pytest.param(
        np.index_exp[STEP_START + timedelta(hours=3) :: timedelta(hours=4), 89.0::-1.0, ::3, "b"::2],
        (slice(3, None, 4), slice(2, None, 2), slice(None, None, 3), slice(1, None, 2)),
        id="every-axis-at-once",
    ),
    # the steps 3, -2 and -3 in the units of every axis, without bounds: hours on the time axis, scale units on the
    # scales (the sign is relative to the direction of the scale: on the scale down -1.0 walks up the positions),
    # positions on the labels, and the four at once
    pytest.param(np.index_exp[:: timedelta(hours=3)], (slice(None, None, 3),), id="time-3h"),
    pytest.param(np.index_exp[:: -timedelta(hours=2)], (slice(None, None, -2),), id="time-minus-2h"),
    pytest.param(np.index_exp[:: -timedelta(hours=3)], (slice(None, None, -3),), id="time-minus-3h"),
    pytest.param(np.index_exp[:, ::1.5], (slice(None), slice(None, None, -3)), id="scale-down-1.5"),
    pytest.param(np.index_exp[:, ::-1.0], (slice(None), slice(None, None, 2)), id="scale-down-minus-1.0"),
    pytest.param(np.index_exp[:, ::-1.5], (slice(None), slice(None, None, 3)), id="scale-down-minus-1.5"),
    pytest.param(np.index_exp[:, :, ::1.5], (slice(None), slice(None), slice(None, None, 3)), id="scale-up-1.5"),
    pytest.param(
        np.index_exp[:, :, ::-1.0], (slice(None), slice(None), slice(None, None, -2)), id="scale-up-minus-1.0"
    ),
    pytest.param(
        np.index_exp[:, :, ::-1.5], (slice(None), slice(None), slice(None, None, -3)), id="scale-up-minus-1.5"
    ),
    pytest.param(
        np.index_exp[:, :, :, ::3], (slice(None), slice(None), slice(None), slice(None, None, 3)), id="labels-3"
    ),
    pytest.param(
        np.index_exp[:, :, :, ::-2], (slice(None), slice(None), slice(None), slice(None, None, -2)), id="labels-minus-2"
    ),
    pytest.param(
        np.index_exp[:, :, :, ::-3], (slice(None), slice(None), slice(None), slice(None, None, -3)), id="labels-minus-3"
    ),
    pytest.param(
        np.index_exp[:: -timedelta(hours=3), ::-1.0, ::1.5, ::-2],
        (slice(None, None, -3), slice(None, None, 2), slice(None, None, 3), slice(None, None, -2)),
        id="every-axis-3-minus-2-minus-3",
    ),
]

invalid_fancy_step_params = [
    pytest.param(np.index_exp[:: timedelta(minutes=30)], id="time-step-not-a-multiple"),
    pytest.param(np.index_exp[:: timedelta(0)], id="time-zero-step"),
    pytest.param(np.index_exp[::1.0], id="time-float-step"),
    pytest.param(np.index_exp[timedelta(hours=1) :: 2], id="time-timedelta-start"),
    pytest.param(np.index_exp[:, ::0.3], id="scale-step-not-a-multiple"),
    pytest.param(np.index_exp[:, ::0.0], id="scale-zero-step"),
    pytest.param(np.index_exp[:, :: timedelta(hours=1)], id="scale-timedelta-step"),
    pytest.param(np.index_exp[:, :, :, ::1.0], id="labels-float-step"),
    pytest.param(np.index_exp[:, :, :, ::"b"], id="labels-string-step"),
    pytest.param(np.index_exp[:, 89.0:86.0:1.0], id="scale-step-walks-away-from-stop"),
]


class TestVArrayStepIndexing:
    """Steps in the index expressions of a VArray convert exactly as for an Array, whatever the grid."""

    @pytest.fixture(
        scope="class", params=[(1, 1, 1, 1), (4, 2, 5, 1), (3, 5, 2, 5)], ids=lambda v: "x".join(map(str, v))
    )
    def described_varray(self, request, client: Client) -> VArray:
        vgrid = request.param
        schema = VArraySchema(dtype=float, dimensions=_step_dimensions(), vgrid=vgrid)
        collection = client.create_collection(f"varray_steps_{'_'.join(map(str, vgrid))}", schema)
        try:
            varray = collection.create()
            varray[:].update(np.arange(24 * 10 * 10 * 5, dtype=float).reshape(24, 10, 10, 5))
            yield varray
        finally:
            collection.delete()

    @pytest.mark.parametrize(("index_exp", "bounds"), fancy_step_params)
    def test_fancy_steps_convert_to_integer_slices(self, described_varray: VArray, index_exp: FancySlice, bounds):
        subset = described_varray[index_exp]
        assert subset.bounds == bounds
        expected = described_varray[:].read()[bounds]
        assert subset.shape == expected.shape
        assert np.array_equal(subset.read(), expected)

    @pytest.mark.parametrize("index_exp", invalid_fancy_step_params)
    def test_steps_of_a_wrong_kind_raise(self, described_varray: VArray, index_exp: FancySlice):
        with pytest.raises(DekerIndexError):
            described_varray[index_exp]

    @pytest.mark.parametrize("index_exp", invalid_step_index_exp_params)
    def test_zero_and_boolean_steps_raise(self, described_varray: VArray, index_exp: Slice):
        with pytest.raises(DekerIndexError):
            described_varray[index_exp]

    @pytest.mark.parametrize(("index_exp", "message"), deker_index_error_params(STEP_START))
    def test_index_errors_are_deker_index_errors(self, described_varray: VArray, index_exp: FancySlice, message: str):
        """Every refused expression raises ``DekerIndexError``, an ``IndexError`` too, with its text as before."""
        with pytest.raises(IndexError) as error:
            described_varray[index_exp]
        assert type(error.value) is DekerIndexError
        assert str(error.value) == message
        assert error.value.__cause__ is None


if __name__ == "__main__":
    pytest.main()


class TestVArrayTimeoutAndCancellation:
    """The timeout of an update of the attributes is the limit of the wait for the lock; both it and the deletion stop
    on a cancelled scope before the adapter.
    """

    @pytest.fixture
    def target(self, inserted_varray_with_attributes):
        return inserted_varray_with_attributes

    @pytest.mark.parametrize(
        ("operation", "method", "args"),
        [
            pytest.param(
                "update_custom_attributes",
                "update_meta_custom_attributes",
                ({"custom_attribute": 0.7},),
                id="attributes",
            ),
        ],
    )
    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [pytest.param({"timeout": 5}, 5, id="given"), pytest.param({}, Sentinel, id="not-given")],
    )
    def test_timeout_reaches_the_adapter(self, target, mocker, operation, method, args, kwargs, expected):
        adapter_call = mocker.patch.object(
            target._adapter if method != "delete_all_by_vid" else target._VArray__array_adapter, method
        )
        getattr(target, operation)(*args, **kwargs)
        assert adapter_call.call_args.kwargs["timeout"] == expected
        assert isinstance(adapter_call.call_args.kwargs["token"], AbstractToken)

    @pytest.mark.parametrize(
        ("operation", "method", "args"),
        [
            pytest.param(
                "update_custom_attributes",
                "update_meta_custom_attributes",
                ({"custom_attribute": 0.7},),
                id="attributes",
            ),
        ],
    )
    @pytest.mark.parametrize("timeout", [0, -1, 1.5, True, "10", None])
    def test_invalid_timeout_is_rejected_before_the_adapter(self, target, mocker, operation, method, args, timeout):
        adapter_call = mocker.patch.object(
            target._adapter if method != "delete_all_by_vid" else target._VArray__array_adapter, method
        )
        with pytest.raises(DekerValidationError):
            getattr(target, operation)(*args, timeout=timeout)
        adapter_call.assert_not_called()

    @pytest.mark.parametrize(
        ("operation", "method", "args"),
        [
            pytest.param(
                "update_custom_attributes",
                "update_meta_custom_attributes",
                ({"custom_attribute": 0.7},),
                id="attributes",
            ),
            pytest.param("delete", "delete_all_by_vid", (), id="delete"),
        ],
    )
    def test_cancelled_scope_stops_before_the_adapter(self, target, mocker, operation, method, args):
        adapter_call = mocker.patch.object(
            target._adapter if method != "delete_all_by_vid" else target._VArray__array_adapter, method
        )
        token = SimpleToken()
        token.cancel()
        with cancellation_scope(token), pytest.raises(DekerCancelledError):
            getattr(target, operation)(*args)
        adapter_call.assert_not_called()


class TestVArrayDelete:
    """The deletion of a VArray: its symlink, every Array, its json file; one emptying of the trash at the end."""

    def test_order_of_the_moves(self, inserted_varray: VArray, mocker: MockerFixture):
        adapter = inserted_varray._adapter
        paths = get_paths(inserted_varray, adapter.collection_path)
        name = inserted_varray.id + adapter.file_ext
        symlinks = list(inserted_varray._VArray__array_adapter._adapter_iter(inserted_varray.id))
        assert len(symlinks) == 8
        arrays = [path for symlink in symlinks for path in (symlink, symlink.readlink())]
        move = mocker.spy(deker_local_adapters.mixin, "move_to_trash")
        inserted_varray.delete()
        assert [call.args[0] for call in move.call_args_list] == [paths.symlink / name, *arrays, paths.main / name]

    @pytest.mark.parametrize(
        ("kwargs", "background", "empty"),
        [
            pytest.param({}, False, True, id="default"),
            pytest.param({"background": True, "_empty_trash": False}, True, False, id="given"),
        ],
    )
    def test_adapters_get_one_emptying_at_the_end(
        self, inserted_varray: VArray, mocker: MockerFixture, kwargs: dict, background: bool, empty: bool
    ):
        """The symlink of the VArray never empties the trash, the Arrays know nothing of it, the json file does."""
        adapter, array_adapter = inserted_varray._adapter, inserted_varray._VArray__array_adapter
        calls = mocker.Mock()
        mocker.patch.object(adapter, "delete", calls.delete)
        mocker.patch.object(array_adapter, "delete_all_by_vid", calls.delete_all_by_vid)
        mocker.patch.object(adapter, "delete_main_file", calls.delete_main_file)
        inserted_varray.delete(**kwargs)
        token = calls.delete.call_args.kwargs["token"]
        assert isinstance(token, AbstractToken)
        assert calls.mock_calls == [
            mocker.call.delete(inserted_varray, background=background, _empty_trash=False, token=token),
            mocker.call.delete_all_by_vid(inserted_varray.id, inserted_varray._VArray__collection, token=token),
            mocker.call.delete_main_file(inserted_varray, background=background, _empty_trash=empty),
        ]


class TestVArrayWhoseFileIsGone:
    """A VArray whose json file is gone does not exist: its metadata calls raise DekerInstanceNotExistsError."""

    @pytest.mark.parametrize("operation", ["update_custom_attributes", "read_meta"])
    @pytest.mark.parametrize("directory_gone", [False, True], ids=["file-gone", "file-and-directory-gone"])
    def test_file_gone_before_the_call(
        self, inserted_varray_with_attributes: VArray, tmp_path: Path, operation: str, directory_gone: bool
    ):
        """The update of the attributes locks the json file first: the file is the one missing."""
        varray = inserted_varray_with_attributes
        file = get_paths(varray, varray._adapter.collection_path).main / (varray.id + varray._adapter.file_ext)
        file.rename(tmp_path / file.name)
        if directory_gone:
            file.parent.rmdir()
        attributes = dict(varray.custom_attributes)
        args = ({"custom_attribute": 0.9},) if operation == "update_custom_attributes" else ()
        with pytest.raises(DekerInstanceNotExistsError) as error:
            getattr(varray, operation)(*args)
        assert str(error.value) == f"{file} doesn't exist"
        assert varray.custom_attributes == attributes

    @pytest.mark.parametrize("operation", ["update_custom_attributes", "read_meta"])
    def test_collection_deleted_before_the_call(self, inserted_varray_with_attributes: VArray, operation: str):
        """The collection of the VArray is deleted: the VArray tells that its collection does not exist."""
        varray = inserted_varray_with_attributes
        attributes = dict(varray.custom_attributes)
        varray._collection.delete()
        args = ({"custom_attribute": 0.9},) if operation == "update_custom_attributes" else ()
        with pytest.raises(DekerCollectionNotExistsError) as error:
            getattr(varray, operation)(*args)
        assert str(error.value) == f"Collection {varray.collection} does not exist at this storage"
        assert varray.custom_attributes == attributes
