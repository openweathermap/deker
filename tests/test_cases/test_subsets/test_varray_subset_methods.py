import time
import traceback

from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from random import randint

import hdf5plugin
import numpy as np
import pytest

from deker_local_adapters import HDF5CompressionOpts, HDF5Options

from tests.parameters.index_exp_params import valid_index_exp_params
from tests.parameters.uri import embedded_uri

from deker.arrays import VArray
from deker.client import Client
from deker.collection import Collection
from deker.errors import DekerArrayError, DekerSubsetError, DekerVSubsetError
from deker.schemas import AttributeSchema, DimensionSchema, TimeDimensionSchema, VArraySchema
from deker.subset import VSubset
from deker.types.private.classes import ArrayPosition
from deker.types.private.typings import Slice
from deker.types.public.classes import Scale

# The VArray of the tests has 10 x 10 x 10 cells and is kept in 8 Arrays of 5 x 5 x 5 cells
ARRAYS_IN_VARRAY = 8

# Bounds of a VSubset to clear and the number of the Arrays that this VSubset covers entirely
CLEARED_BOUNDS = [
    pytest.param(np.index_exp[:], 8, id="whole VArray"),
    pytest.param(np.index_exp[:5], 4, id="4 Arrays entirely"),
    pytest.param(np.index_exp[:5, :5, :5], 1, id="1 Array entirely"),
    pytest.param(np.index_exp[:6], 4, id="4 Arrays entirely and 4 partly"),
    pytest.param(np.index_exp[1:4, 1:4, 1:4], 0, id="1 Array partly"),
    pytest.param(np.index_exp[2:8, 2:8, 2:8], 0, id="8 Arrays partly"),
]


def array_files(varray: VArray) -> list[Path]:
    """Returns the files of the Arrays in the collection of the VArray.

    :param varray: VArray object
    """
    adapter = varray._VArray__array_adapter
    directory = varray._VArray__collection.path / adapter.ctx.config.array_data_directory
    return sorted(directory.rglob(f"*{adapter.file_ext}"))


def count_array_files(varray: VArray) -> int:
    """Returns the number of the files of the Arrays in the collection of the VArray.

    :param varray: VArray object
    """
    return len(array_files(varray))


class TestVSubsetClearReclaimsSpace:
    """Tests of what a clear of a VSubset does to the Arrays that the VSubset covers entirely."""

    @pytest.mark.parametrize(("bounds", "covered_entirely"), CLEARED_BOUNDS)
    @pytest.mark.parametrize(
        "client_arguments",
        [
            pytest.param({}, id="by default"),
            pytest.param({"auto_reclaim_space": True}, id="turned on"),
        ],
    )
    def test_clear_deletes_arrays_covered_entirely(
        self,
        root_path: Path,
        inserted_varray: VArray,
        array_data: np.ndarray,
        client_arguments: dict,
        bounds: Slice,
        covered_entirely: int,
    ):
        """Tests that with the automatic removal a clear deletes the files of the Arrays that it covers entirely.

        :param root_path: path to directory with collections
        :param inserted_varray: VArray with data
        :param array_data: data of the VArray
        :param client_arguments: arguments of the client that turn the automatic removal on
        :param bounds: bounds of the VSubset
        :param covered_entirely: number of the Arrays that the VSubset covers entirely
        """
        expected = array_data.copy()
        expected[bounds] = np.nan
        with Client(str(embedded_uri(root_path)), loglevel="ERROR", **client_arguments) as client:
            collection = client.get_collection(inserted_varray.collection)
            varray = collection.filter({"id": inserted_varray.id}).last()

            varray[bounds].clear()

            assert count_array_files(varray) == ARRAYS_IN_VARRAY - covered_entirely
            assert np.array_equal(varray[:].read(), expected, equal_nan=True)

    @pytest.mark.parametrize(("bounds", "covered_entirely"), CLEARED_BOUNDS)
    def test_clear_keeps_arrays_covered_entirely_without_auto_reclaim(
        self,
        client_without_auto_reclaim: Client,
        inserted_varray: VArray,
        array_data: np.ndarray,
        bounds: Slice,
        covered_entirely: int,
    ):
        """Tests that without the automatic removal a clear keeps the file of every Array and empties its cells.

        :param client_without_auto_reclaim: Client that removes nothing by itself
        :param inserted_varray: VArray with data
        :param array_data: data of the VArray
        :param bounds: bounds of the VSubset
        :param covered_entirely: number of the Arrays that the VSubset covers entirely
        """
        collection = client_without_auto_reclaim.get_collection(inserted_varray.collection)
        varray = collection.filter({"id": inserted_varray.id}).last()
        expected = array_data.copy()
        expected[bounds] = np.nan
        files_before = array_files(varray)
        assert len(files_before) == ARRAYS_IN_VARRAY

        varray[bounds].clear()

        assert array_files(varray) == files_before
        assert sum(1 for _ in collection.arrays) == ARRAYS_IN_VARRAY
        assert np.array_equal(varray[:].read(), expected, equal_nan=True)

    @pytest.mark.parametrize(("bounds", "covered_entirely"), CLEARED_BOUNDS)
    def test_cleared_arrays_take_new_data_without_auto_reclaim(
        self,
        client_without_auto_reclaim: Client,
        inserted_varray: VArray,
        array_data: np.ndarray,
        bounds: Slice,
        covered_entirely: int,
    ):
        """Tests that the Arrays that are kept after a clear are written again without new files.

        :param client_without_auto_reclaim: Client that removes nothing by itself
        :param inserted_varray: VArray with data
        :param array_data: data of the VArray
        :param bounds: bounds of the VSubset
        :param covered_entirely: number of the Arrays that the VSubset covers entirely
        """
        collection = client_without_auto_reclaim.get_collection(inserted_varray.collection)
        varray = collection.filter({"id": inserted_varray.id}).last()
        files_before = array_files(varray)
        varray[bounds].clear()

        varray[:].update(array_data + 1)

        assert array_files(varray) == files_before
        assert np.array_equal(varray[:].read(), array_data + 1)

    @pytest.mark.parametrize(("bounds", "covered_entirely"), CLEARED_BOUNDS)
    def test_clear_follows_setting_of_its_own_client(
        self,
        client_without_auto_reclaim: Client,
        inserted_varray: VArray,
        bounds: Slice,
        covered_entirely: int,
    ):
        """Tests that two clients of one storage clear a VArray each by its own setting.

        :param client_without_auto_reclaim: Client that removes nothing by itself
        :param inserted_varray: VArray with data, which belongs to a client with the automatic removal
        :param bounds: bounds of the VSubset
        :param covered_entirely: number of the Arrays that the VSubset covers entirely
        """
        collection = client_without_auto_reclaim.get_collection(inserted_varray.collection)
        kept_varray = collection.filter({"id": inserted_varray.id}).last()

        kept_varray[bounds].clear()
        assert count_array_files(inserted_varray) == ARRAYS_IN_VARRAY

        inserted_varray[bounds].clear()
        assert count_array_files(inserted_varray) == ARRAYS_IN_VARRAY - covered_entirely

        kept_varray[bounds].clear()
        assert count_array_files(inserted_varray) == ARRAYS_IN_VARRAY - covered_entirely

    @pytest.mark.parametrize(("bounds", "covered_entirely"), CLEARED_BOUNDS)
    def test_clear_creates_no_arrays_without_auto_reclaim(
        self,
        client_without_auto_reclaim: Client,
        varray_collection: Collection,
        array_data: np.ndarray,
        bounds: Slice,
        covered_entirely: int,
    ):
        """Tests that without the automatic removal a clear keeps the only Array of a VArray and creates no others.

        :param client_without_auto_reclaim: Client that removes nothing by itself
        :param varray_collection: Collection of VArrays
        :param array_data: data of a whole VArray
        :param bounds: bounds of the VSubset
        :param covered_entirely: number of the Arrays that the VSubset would cover entirely in a full VArray
        """
        collection = client_without_auto_reclaim.get_collection(varray_collection.name)
        varray = collection.create()
        written_bounds = np.index_exp[:5, :5, :5]
        varray[written_bounds].update(array_data[written_bounds])
        expected = np.full(array_data.shape, np.nan)
        expected[written_bounds] = array_data[written_bounds]
        expected[bounds] = np.nan

        varray[bounds].clear()

        assert count_array_files(varray) == 1
        assert np.array_equal(varray[:].read(), expected, equal_nan=True)

    @pytest.mark.parametrize(("bounds", "covered_entirely"), CLEARED_BOUNDS)
    def test_clear_of_varray_without_data_creates_no_arrays_without_auto_reclaim(
        self,
        client_without_auto_reclaim: Client,
        varray_collection: Collection,
        bounds: Slice,
        covered_entirely: int,
    ):
        """Tests that without the automatic removal a clear of a VArray that has no data creates no Arrays.

        :param client_without_auto_reclaim: Client that removes nothing by itself
        :param varray_collection: Collection of VArrays
        :param bounds: bounds of the VSubset
        :param covered_entirely: number of the Arrays that the VSubset would cover entirely in a full VArray
        """
        collection = client_without_auto_reclaim.get_collection(varray_collection.name)
        varray = collection.create()

        varray[bounds].clear()

        assert count_array_files(varray) == 0
        assert np.isnan(varray[:].read()).all()


class TestVArraySubset:
    @pytest.mark.parametrize(
        "slice_,result",
        (
            (
                (slice(None, None, None)),
                [
                    ArrayPosition(
                        vposition=(0, 0),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(0, 5), slice(0, 2)),
                    ),
                    ArrayPosition(
                        vposition=(0, 1),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(0, 5), slice(2, 4)),
                    ),
                    ArrayPosition(
                        vposition=(0, 2),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(0, 5), slice(4, 6)),
                    ),
                    ArrayPosition(
                        vposition=(0, 3),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(0, 5), slice(6, 8)),
                    ),
                    ArrayPosition(
                        vposition=(0, 4),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(0, 5), slice(8, 10)),
                    ),
                    ArrayPosition(
                        vposition=(1, 0),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(5, 10), slice(0, 2)),
                    ),
                    ArrayPosition(
                        vposition=(1, 1),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(5, 10), slice(2, 4)),
                    ),
                    ArrayPosition(
                        vposition=(1, 2),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(5, 10), slice(4, 6)),
                    ),
                    ArrayPosition(
                        vposition=(1, 3),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(5, 10), slice(6, 8)),
                    ),
                    ArrayPosition(
                        vposition=(1, 4),
                        bounds=(slice(None, None), slice(None, None)),
                        data_slice=(slice(5, 10), slice(8, 10)),
                    ),
                ],
            ),
            (
                (slice(3, 6), slice(0, 5)),
                [
                    ArrayPosition(
                        vposition=(0, 0),
                        bounds=(slice(3, 5), slice(None, None, None)),
                        data_slice=(slice(0, 2), slice(0, 2)),
                    ),
                    ArrayPosition(
                        vposition=(0, 1),
                        bounds=(slice(3, 5), slice(None, None, None)),
                        data_slice=(slice(0, 2), slice(2, 4)),
                    ),
                    ArrayPosition(
                        vposition=(0, 2),
                        bounds=(slice(3, 5), slice(0, 1)),
                        data_slice=(slice(0, 2), slice(4, 5)),
                    ),
                    ArrayPosition(
                        vposition=(1, 0),
                        bounds=(slice(0, 1), slice(None, None, None)),
                        data_slice=(slice(2, 3), slice(0, 2)),
                    ),
                    ArrayPosition(
                        vposition=(1, 1),
                        bounds=(slice(0, 1), slice(None, None, None)),
                        data_slice=(slice(2, 3), slice(2, 4)),
                    ),
                    ArrayPosition(
                        vposition=(1, 2),
                        bounds=(slice(0, 1), slice(0, 1)),
                        data_slice=(slice(2, 3), slice(4, 5)),
                    ),
                ],
            ),
            (
                (0, slice(1, 5)),
                [
                    ArrayPosition(
                        vposition=(0, 0),
                        bounds=(0, slice(1, 2, None)),
                        data_slice=(slice(0, 1, None),),
                    ),
                    ArrayPosition(
                        vposition=(0, 1),
                        bounds=(0, slice(None, None, None)),
                        data_slice=(slice(1, 3, None),),
                    ),
                    ArrayPosition(
                        vposition=(0, 2),
                        bounds=(0, slice(0, 1, None)),
                        data_slice=(slice(3, 4, None),),
                    ),
                ],
            ),
        ),
    )
    def test_subset_calc_array_2dimension(
        self, slice_: tuple[slice, ...], result: tuple, client: Client, name: str
    ):
        """Test correctness of arrays calculation in vsubset for 2 dimensional array."""
        dimensions = [
            DimensionSchema(name="x", size=10),
            DimensionSchema(name="y", size=10),
        ]

        array_schema = VArraySchema(
            dtype=float,
            dimensions=dimensions,  # type: ignore[arg-type]
            vgrid=(2, 5),
            attributes=[
                AttributeSchema(name="cl", dtype=float, primary=False),
            ],
        )
        new_collection = client.create_collection(name, schema=array_schema)
        varray = new_collection.create(primary_attributes={}, custom_attributes={})

        assert varray[slice_]._VSubset__arrays == result
        new_collection.delete()

    @pytest.mark.parametrize(
        "slice_,result",
        (
            (
                slice(None, None),
                [
                    ArrayPosition(
                        vposition=(0, 0, 0),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(0, 5),) * 3,
                    ),
                    ArrayPosition(
                        vposition=(0, 0, 1),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(0, 5), slice(0, 5), slice(5, 10)),
                    ),
                    ArrayPosition(
                        vposition=(0, 1, 0),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(0, 5), slice(5, 10), slice(0, 5)),
                    ),
                    ArrayPosition(
                        vposition=(0, 1, 1),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(0, 5), slice(5, 10), slice(5, 10)),
                    ),
                    ArrayPosition(
                        vposition=(1, 0, 0),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(5, 10), slice(0, 5), slice(0, 5)),
                    ),
                    ArrayPosition(
                        vposition=(1, 0, 1),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(5, 10), slice(0, 5), slice(5, 10)),
                    ),
                    ArrayPosition(
                        vposition=(1, 1, 0),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(5, 10), slice(5, 10), slice(0, 5)),
                    ),
                    ArrayPosition(
                        vposition=(1, 1, 1),
                        bounds=(slice(None, None),) * 3,
                        data_slice=(slice(5, 10),) * 3,
                    ),
                ],
            ),
        ),
    )
    def test_subset_calc_array_3dimension(
        self, slice_: tuple[slice, ...], result: tuple, client: Client, name: str
    ):
        """Test correctness of arrays calculation in vsubset for 3 dimensional array."""
        dimensions = [
            DimensionSchema(name="x", size=10),
            DimensionSchema(name="y", size=10),
            DimensionSchema(name="z", size=10),
        ]

        array_schema = VArraySchema(
            dtype=float,
            dimensions=dimensions,  # type: ignore[arg-type]
            vgrid=(2, 2, 2),
            attributes=[
                AttributeSchema(name="cl", dtype=float, primary=False),
            ],
        )
        new_collection = client.create_collection(name, schema=array_schema)
        varray = new_collection.create(primary_attributes={}, custom_attributes={})

        assert varray[slice_]._VSubset__arrays == result
        new_collection.delete()

    def test_vsubset_update_and_read_data(self, varray: VArray):
        """Test vsubset update and read methods."""
        find = varray._VArray__collection.filter({"id": varray.id})  # type: ignore[attr-defined]
        array = find.first()
        assert array is None
        varray._adapter.create(varray)
        array = find.first()
        assert array is not None
        data = np.ones(shape=varray.shape, dtype=varray.dtype)
        vsubset: VSubset = varray[:]
        vsubset.update(data)
        result = vsubset.read()
        assert data.tolist() == result.tolist()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_update_vsubset_raises_on_no_data(
        self, varray_collection: Collection, index_exp: Slice
    ):
        """Tests if subset updates itself correctly.

        :param varray_collection: Pre created collection
        :param index_exp: Slice for a varray
        """
        array: VArray = varray_collection.create()
        with pytest.raises(DekerArrayError):
            assert array[:].update(None)

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_read_vsubset_nans(self, varray_collection: Collection, index_exp: Slice):
        varray = varray_collection.create()
        vsubset = varray[index_exp]
        data = vsubset.read()
        assert np.isnan(data).all()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_clear_vsubset(
        self, varray_collection: Collection, array_data: np.ndarray, index_exp: Slice
    ):
        varray: VArray = varray_collection.create()
        vsubset: VSubset = varray[:]
        vsubset.update(array_data)
        try:
            vsubset: VSubset = varray[index_exp]
            data = vsubset.read()
            assert (data == array_data[index_exp]).all()
            vsubset.clear()
            data = vsubset.read()
            assert np.isnan(data).all()
        finally:
            varray.delete()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_clear_vsubset_with_no_data(self, varray_collection: Collection, index_exp: Slice):
        varray = varray_collection.create()
        try:
            vsubset = varray[index_exp]
            vsubset.clear()
            data = vsubset.read()
            assert np.isnan(data).all()
        finally:
            varray.delete()

    def test_vsubset_read_no_data(self, varray_collection: Collection):
        varray = varray_collection.create()
        vsubset = varray[:]
        data = vsubset.read()
        assert np.isnan(data).all()

    def test_vsubset_arrays_calc_1dim(self, client: Client):
        """Test correctness of array calculation for 1 dimensional array"""
        dimensions = [
            DimensionSchema(name="x", size=6),
        ]

        array_schema = VArraySchema(
            dtype=float,
            dimensions=dimensions,  # type: ignore[arg-type]
            vgrid=(3,),
        )
        collection = client.create_collection("1dim_col", array_schema)
        varray = collection.create()
        data = np.zeros(shape=(6,))
        varray[:].update(data)
        # Check full:
        assert varray[:]._VSubset__arrays == [
            ArrayPosition((0,), (slice(None, None),), (slice(0, 2),)),
            ArrayPosition((1,), (slice(None, None),), (slice(2, 4),)),
            ArrayPosition((2,), (slice(None, None),), (slice(4, 6),)),
        ]
        # Check part:
        assert varray[:3]._VSubset__arrays == [
            ArrayPosition((0,), (slice(None, None),), (slice(0, 2),)),
            ArrayPosition((1,), (slice(0, 1),), (slice(2, 3),)),
        ]

        # Check one:
        subset = varray[3]
        assert subset._VSubset__arrays == [
            ArrayPosition(
                (1,),
                (1,),
                (),
            ),
        ]
        assert subset.read() == data[3]
        collection.delete()

    def test_vsubset_arrays_calc_2dim(self, client: Client):
        """Test correctness of array calculation for 2 dimensional array"""
        dimensions = [
            DimensionSchema(name="x", size=6),
            DimensionSchema(name="y", size=6),
        ]

        array_schema = VArraySchema(
            dtype=float,
            dimensions=dimensions,  # type: ignore[arg-type]
            vgrid=(3, 3),
        )
        coll = client.create_collection("2dim_col", array_schema)
        varray = coll.create()
        # Check full:
        assert varray[:]._VSubset__arrays == [
            ArrayPosition(
                (0, 0), (slice(None, None), slice(None, None)), (slice(0, 2), slice(0, 2))
            ),
            ArrayPosition(
                (0, 1), (slice(None, None), slice(None, None)), (slice(0, 2), slice(2, 4))
            ),
            ArrayPosition(
                (0, 2), (slice(None, None), slice(None, None)), (slice(0, 2), slice(4, 6))
            ),
            ArrayPosition(
                (1, 0), (slice(None, None), slice(None, None)), (slice(2, 4), slice(0, 2))
            ),
            ArrayPosition(
                (1, 1), (slice(None, None), slice(None, None)), (slice(2, 4), slice(2, 4))
            ),
            ArrayPosition(
                (1, 2), (slice(None, None), slice(None, None)), (slice(2, 4), slice(4, 6))
            ),
            ArrayPosition(
                (2, 0), (slice(None, None), slice(None, None)), (slice(4, 6), slice(0, 2))
            ),
            ArrayPosition(
                (2, 1), (slice(None, None), slice(None, None)), (slice(4, 6), slice(2, 4))
            ),
            ArrayPosition(
                (2, 2), (slice(None, None), slice(None, None)), (slice(4, 6), slice(4, 6))
            ),
        ]
        # Check half:
        assert varray[:3, :]._VSubset__arrays == [
            ArrayPosition(
                (0, 0), (slice(None, None), slice(None, None)), (slice(0, 2), slice(0, 2))
            ),
            ArrayPosition(
                (0, 1), (slice(None, None), slice(None, None)), (slice(0, 2), slice(2, 4))
            ),
            ArrayPosition(
                (0, 2), (slice(None, None), slice(None, None)), (slice(0, 2), slice(4, 6))
            ),
            ArrayPosition((1, 0), (slice(0, 1), slice(None, None)), (slice(2, 3), slice(0, 2))),
            ArrayPosition((1, 1), (slice(0, 1), slice(None, None)), (slice(2, 3), slice(2, 4))),
            ArrayPosition((1, 2), (slice(0, 1), slice(None, None)), (slice(2, 3), slice(4, 6))),
        ]

        # Check part
        assert varray[1:5, 1:5]._VSubset__arrays == [
            ArrayPosition((0, 0), (slice(1, 2), slice(1, 2)), (slice(0, 1), slice(0, 1))),
            ArrayPosition(
                (0, 1),
                (
                    slice(1, 2),
                    slice(None, None),
                ),
                (slice(0, 1), slice(1, 3)),
            ),
            ArrayPosition(
                (0, 2),
                (
                    slice(1, 2),
                    slice(0, 1),
                ),
                (slice(0, 1), slice(3, 4)),
            ),
            ArrayPosition(
                (1, 0),
                (
                    slice(None, None),
                    slice(1, 2),
                ),
                (slice(1, 3), slice(0, 1)),
            ),
            ArrayPosition(
                (1, 1), (slice(None, None), slice(None, None)), (slice(1, 3), slice(1, 3))
            ),
            ArrayPosition(
                (1, 2),
                (
                    slice(None, None),
                    slice(0, 1),
                ),
                (slice(1, 3), slice(3, 4)),
            ),
            ArrayPosition(
                (2, 0),
                (
                    slice(0, 1),
                    slice(1, 2),
                ),
                (slice(3, 4), slice(0, 1)),
            ),
            ArrayPosition(
                (2, 1),
                (
                    slice(0, 1),
                    slice(None, None),
                ),
                (slice(3, 4), slice(1, 3)),
            ),
            ArrayPosition((2, 2), (slice(0, 1), slice(0, 1)), (slice(3, 4), slice(3, 4))),
        ]

        # Check one dimension
        assert varray[1, :]._VSubset__arrays == [
            ArrayPosition((0, 0), (1, slice(None, None)), (slice(0, 2),)),
            ArrayPosition(
                (0, 1),
                (
                    1,
                    slice(None, None),
                ),
                (slice(2, 4),),
            ),
            ArrayPosition(
                (0, 2),
                (
                    1,
                    slice(None, None),
                ),
                (slice(4, 6),),
            ),
        ]
        coll.delete()

    def test_vsubset_arrays_calc_3dim(self, client):
        """Tests vsubset array calculation for 3 dimensional array."""
        dimensions = [
            DimensionSchema(name="x", size=6),
            DimensionSchema(name="y", size=6),
            DimensionSchema(name="z", size=6),
        ]
        array_schema = VArraySchema(
            dtype=np.int8,
            dimensions=dimensions,
            vgrid=(3, 3, 3),
        )
        coll = client.create_collection(name="3dim", schema=array_schema)
        varray = coll.create()
        data = (
            np.arange(6 * 6 * 6).astype(np.int8).reshape((6, 6, 6))
        )  # wraps past 127 like numpy 1 did
        varray[:].update(data)

        # Check full
        assert (varray[:].read() == data[:]).all()

        # Check half
        half = np.index_exp[:3, :, :]
        assert (varray[half].read() == data[half]).all()

        # Check quarter
        quarter = np.index_exp[:3, :3, :]
        assert (varray[quarter].read() == data[quarter]).all()

        # Check part
        part = np.index_exp[:3, :3, :3]
        assert (varray[part].read() == data[part]).all()

        # Check one
        one = np.index_exp[1, 2, 3]
        assert varray[one].read() == data[one]

        # Check write
        value = np.int8(-1)
        varray[one].update(value)
        assert varray[one].read() == value

        coll.delete()

    def test_DekerVSubsetError_exception_group(
        self, inserted_varray: VArray, root_path, varray_collection: Collection
    ):
        """Test raise of DekerVSubsetError."""
        excs = [ValueError, TypeError, FileExistsError, FileNotFoundError, EOFError]
        sleep_time = randint(1, 5)

        def raise_exc(exc):
            time.sleep(sleep_time)
            raise exc(f"This is {exc.__name__}")

        def catch_errors(threads_results):
            exceptions = []
            for result in threads_results:
                try:
                    result.result()
                except Exception as e:
                    exceptions.append(repr(e) + "\n" + traceback.format_exc(-1))
            if exceptions:
                raise DekerVSubsetError("ExceptionGroup works", exceptions)

        timer = time.monotonic()
        with ThreadPoolExecutor(len(excs)) as pool:
            futures = [pool.submit(raise_exc, exc) for exc in excs]

        with pytest.raises(DekerVSubsetError):
            assert catch_errors(threads_results=futures)
        # catch_errors(threads_results=futures)

        test_time = int(time.monotonic() - timer)
        assert test_time <= sleep_time


class TestVSubsetForXArray:
    @pytest.fixture(scope="class")
    def full_described_varray(self, client) -> VArray:
        dims = [
            TimeDimensionSchema(
                name="dt",
                size=24,
                start_value=datetime(2023, 1, 1, tzinfo=timezone.utc),
                step=timedelta(hours=1),
            ),
            DimensionSchema(
                name="y", size=721, scale=Scale(start_value=90.0, step=-0.25, name="lat")
            ),
            DimensionSchema(
                name="x", size=1440, scale=Scale(start_value=-180.0, step=0.25, name="lon")
            ),
            DimensionSchema(name="layers", size=3, labels=["temp", "pres", "pcp"]),
        ]

        attrs = [
            AttributeSchema(name="ca", dtype=int, primary=False),
            AttributeSchema(name="pa", dtype=int, primary=True),
        ]
        schema = VArraySchema(dtype=float, dimensions=dims, attributes=attrs, vgrid=(24, 1, 1, 1))
        options = HDF5Options(compression_opts=HDF5CompressionOpts(**hdf5plugin.Zstd(2)))
        col = client.create_collection("described_coll", schema, options)
        try:
            array = col.create({"pa": 1, "ca": 0})
            yield array
        finally:
            col.delete()

    @pytest.fixture(scope="class")
    def not_described_varray(self, client) -> VArray:
        dims = [
            TimeDimensionSchema(
                name="dt",
                size=24,
                start_value=datetime(2023, 1, 1, tzinfo=timezone.utc),
                step=timedelta(hours=1),
            ),
            DimensionSchema(name="y", size=721),
            DimensionSchema(name="x", size=1440),
            DimensionSchema(name="layers", size=3),
        ]

        attrs = [
            AttributeSchema(name="ca", dtype=int, primary=False),
            AttributeSchema(name="pa", dtype=int, primary=True),
        ]
        schema = VArraySchema(dtype=float, dimensions=dims, attributes=attrs, vgrid=(24, 1, 1, 1))
        options = HDF5Options(compression_opts=HDF5CompressionOpts(**hdf5plugin.Zstd(2)))
        col = client.create_collection("not_described_coll", schema, options)
        try:
            array = col.create({"pa": 1, "ca": 0})
            yield array
        finally:
            col.delete()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_vsubset_description_on_read_xarray(
        self, varray_collection: Collection, index_exp: Slice
    ):
        varray: VArray = varray_collection.create()
        vsubset = varray[index_exp]

        if vsubset.shape == ():
            with pytest.raises(DekerSubsetError):
                assert vsubset.read_xarray()
        else:
            try:
                xarray = vsubset.read_xarray()
                assert xarray.attrs["primary_attributes"] == varray.primary_attributes
                assert xarray.attrs["custom_attributes"] == varray.custom_attributes

                ds = xarray.to_dataset()
                assert ds

                # cannot set assert conversion to pandas.DataFrame as all data is np.NaN
                # and cannot be compared with pandas.DataFrame suggested methods
                xarray.to_dataframe()  # so just trying to create it
            except Exception as e:
                raise AssertionError(e)

    @pytest.mark.parametrize(
        ("index_exp", "expected"),
        [
            (
                np.index_exp[:],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[0],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[:, 0],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": [90.0],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[:, :, 0],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": [-180],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[:, :, :, 1],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["pres"],
                    }
                ),
            ),
            (
                np.index_exp[0, 1, 2],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [89.75],
                        "x": [-179.5],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[0, 1, 2, 0],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [89.75],
                        "x": [-179.5],
                        "layers": ["temp"],
                    }
                ),
            ),
            (
                np.index_exp[0:1],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[0:1, 1:2],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [89.75],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[0:1, 1:2, 2:3],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [89.75],
                        "x": [-179.5],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[0:1, 1:2, 2:3, 0:1],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [89.75],
                        "x": [-179.5],
                        "layers": ["temp"],
                    }
                ),
            ),
            (
                np.index_exp[6:12],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(6, 12)
                        ],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[:, 6:12],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": [88.5, 88.25, 88.0, 87.75, 87.5, 87.25],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[:, :, 6:12],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": [-178.5, -178.25, -178.0, -177.75, -177.5, -177.25],
                        "layers": ["temp", "pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[:, :, :, :2],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": np.around(np.arange(90, -91, -0.25), 2).tolist()[:721],
                        "x": np.around(np.arange(-180, 180, 0.25), 2).tolist()[:1440],
                        "layers": ["temp", "pres"],
                    }
                ),
            ),
            (
                np.index_exp[22:, 719:, 1438:, 1:],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, 22, tzinfo=timezone.utc),
                            datetime(2023, 1, 1, 23, tzinfo=timezone.utc),
                        ],
                        "y": [-89.75, -90.0],
                        "x": [179.5, 179.75],
                        "layers": ["pres", "pcp"],
                    }
                ),
            ),
            (
                np.index_exp[-1, -1, -1, -1],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, 23, 0, tzinfo=timezone.utc)],
                        "y": [-90.0],
                        "x": [179.75],
                        "layers": ["pcp"],
                    }
                ),
            ),
            (
                np.index_exp[-2, -2, -2, -2],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, 22, 0, tzinfo=timezone.utc)],
                        "y": [-89.75],
                        "x": [179.5],
                        "layers": ["pres"],
                    }
                ),
            ),
            (
                np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, "pcp"],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc)],
                        "y": [-3.5],
                        "x": [16.5],
                        "layers": ["pcp"],
                    }
                ),
            ),
        ],
    )
    def test_vsubset_description(self, full_described_varray: VArray, index_exp: Slice, expected):
        subset = full_described_varray[index_exp]
        assert subset.describe() == expected

    @pytest.mark.parametrize(
        ("index_exp", "expected"),
        [
            (
                np.index_exp[:],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": list(range(721)),
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[0],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": list(range(721)),
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[:, 0],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": [0],
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[:, :, 0],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": list(range(721)),
                        "x": [0],
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[:, :, :, 1],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": list(range(721)),
                        "x": list(range(1440)),
                        "layers": [1],
                    }
                ),
            ),
            (
                np.index_exp[0, 1, 2],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [1],
                        "x": [2],
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[0, 1, 2, 0],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [1],
                        "x": [2],
                        "layers": [0],
                    }
                ),
            ),
            (
                np.index_exp[0:1],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": list(range(721)),
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[0:1, 1:2],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [1],
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[0:1, 1:2, 2:3],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [1],
                        "x": [2],
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[0:1, 1:2, 2:3, 0:1],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc)],
                        "y": [1],
                        "x": [2],
                        "layers": [0],
                    }
                ),
            ),
            (
                np.index_exp[6:12],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(6, 12)
                        ],
                        "y": list(range(721)),
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[:, 6:12],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": [6, 7, 8, 9, 10, 11],
                        "x": list(range(1440)),
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[:, :, 6:12],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": list(range(721)),
                        "x": [6, 7, 8, 9, 10, 11],
                        "layers": list(range(3)),
                    }
                ),
            ),
            (
                np.index_exp[:, :, :, :2],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n
                            for n in range(24)
                        ],
                        "y": list(range(721)),
                        "x": list(range(1440)),
                        "layers": [0, 1],
                    }
                ),
            ),
            (
                np.index_exp[22:, 719:, 1438:, 1:],
                OrderedDict(
                    {
                        "dt": [
                            datetime(2023, 1, 1, 22, tzinfo=timezone.utc),
                            datetime(2023, 1, 1, 23, tzinfo=timezone.utc),
                        ],
                        "y": [719, 720],
                        "x": [1438, 1439],
                        "layers": [1, 2],
                    }
                ),
            ),
            (
                np.index_exp[-1, -1, -1, -1],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, 23, 0, tzinfo=timezone.utc)],
                        "y": [720],
                        "x": [1439],
                        "layers": [2],
                    }
                ),
            ),
            (
                np.index_exp[-2, -2, -2, -2],
                OrderedDict(
                    {
                        "dt": [datetime(2023, 1, 1, 22, 0, tzinfo=timezone.utc)],
                        "y": [719],
                        "x": [1438],
                        "layers": [1],
                    }
                ),
            ),
        ],
    )
    def test_vsubset_index_description(
        self, not_described_varray: VArray, index_exp: Slice, expected
    ):
        subset = not_described_varray[index_exp]
        assert subset.describe() == expected

    @pytest.mark.parametrize(
        "index_exp",
        [
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, "pcp"],
            np.index_exp[0, 0, 0, 4],
            np.index_exp[::-1],
            np.index_exp[::2],
        ],
    )
    def test_not_described_subset_raises(self, not_described_varray, index_exp):
        with pytest.raises(IndexError):
            assert not_described_varray[index_exp]

    @pytest.mark.parametrize(
        "index_exp",
        [
            np.index_exp[1.0, -3.5, 16.5, "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), "-3.5", 16.5, "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, "16.5", "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, 1.0],
            np.index_exp[0, 0, 0, 4],
            np.index_exp[::-1],
            np.index_exp[::2],
        ],
    )
    def test_described_vsubset_raises(self, full_described_varray, index_exp):
        with pytest.raises(IndexError):
            assert full_described_varray[index_exp]

    @pytest.mark.parametrize(
        "index_exp",
        [
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, "pcp"],
            np.index_exp[1.0, -3.5, 16.5, "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), "-3.5", 16.5, "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, "16.5", "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, 1.0],
            np.index_exp[0, 0, 0, 4],
            np.index_exp[::-1],
            np.index_exp[::2],
        ],
    )
    def test_not_described_vsubset_raises(self, not_described_varray, index_exp):
        with pytest.raises(IndexError):
            assert not_described_varray[index_exp]


if __name__ == "__main__":
    pytest.main()
