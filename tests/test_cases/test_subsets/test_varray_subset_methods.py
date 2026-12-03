import os
import time
import uuid

from collections import OrderedDict
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from threading import Event
from typing import Any

import deker_local_adapters.mixin
import h5py
import hdf5plugin
import numpy as np
import pytest

from cantok import AbstractToken, DefaultToken, SimpleToken
from deker_local_adapters import HDF5CompressionOpts, HDF5Options
from deker_tools.cancel import TokenCancelledError, cancellation_scope
from deker_tools.slices import positive_bounds
from deker_tools.typings import Sentinel
from pytest_mock import MockerFixture

from tests.fixtures.collection import SteppedCollections
from tests.parameters.index_exp_params import STEPPED_INDEX_EXPS, valid_index_exp_params, varray_step_cases
from tests.test_cases.test_subsets.test_array_subset_methods import (
    CLEARING_CELLS,
    CLEARING_FILL,
    CLEARING_LOOKALIKE_WRITES,
    WRITTEN_BEFORE,
)

from deker.arrays import Array, VArray
from deker.client import Client
from deker.collection import Collection
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerArrayError,
    DekerCancelledError,
    DekerCollectionNotExistsError,
    DekerCriticalError,
    DekerIndexError,
    DekerInstanceNotExistsError,
    DekerLockError,
    DekerSubsetError,
    DekerTimeoutError,
    DekerValidationError,
    DekerVSubsetError,
)
from deker.flock import Flock
from deker.schemas import AttributeSchema, DimensionSchema, TimeDimensionSchema, VArraySchema
from deker.subset import Subset, VSubset, _array_positions, _ArrayBounds, _split_axis
from deker.tools import get_main_path
from deker.types.private.classes import ArrayPosition, ArrayPositionedData, Paths
from deker.types.private.typings import Slice
from deker.types.public.classes import Scale


class FailAt:
    """The worker of the Arrays of a VArray write that fails with the error given for the position, writing nothing."""

    def __init__(self, errors: dict[tuple[int, ...], Exception]) -> None:
        self.errors = errors

    def __call__(self, array_data: ArrayPositionedData, *, timeout: Any, token: AbstractToken) -> None:
        error = self.errors.get(array_data.vposition)
        if error is not None:
            raise error


class TestVArraySubset:
    @pytest.mark.parametrize(
        ("slice_", "result"),
        [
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
        ],
    )
    def test_subset_calc_array_2dimension(self, slice_: tuple[slice, ...], result: tuple, client: Client, name: str):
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
        ("slice_", "result"),
        [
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
        ],
    )
    def test_subset_calc_array_3dimension(self, slice_: tuple[slice, ...], result: tuple, client: Client, name: str):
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

    def test_read_does_not_describe_the_subsets_when_the_log_is_off(self, inserted_varray: VArray, mocker):
        """Neither the VSubset nor the Subsets of its Arrays are turned into strings at the ERROR level."""
        vsubset_described = mocker.spy(VSubset, "__str__")
        subset_described = mocker.spy(Subset, "__str__")
        inserted_varray[0].read()
        assert vsubset_described.call_count == 0
        assert subset_described.call_count == 0

    def test_read_describes_the_subsets_when_the_log_is_on(self, inserted_varray: VArray, deker_log, mocker):
        vsubset_described = mocker.spy(VSubset, "__str__")
        inserted_varray[0].read()
        assert vsubset_described.call_count > 0
        assert any("data read" in record.message for record in deker_log.records)

    @pytest.mark.parametrize(
        ("index_exp", "bounds"),
        [(0, "[0]"), ((slice(0, 2), 1), "[0:2, 1]"), ((slice(None), slice(None, None, 2)), "[:, ::2]")],
    )
    def test_repr_names_the_bounds_the_shape_and_the_varray(
        self, inserted_varray: VArray, index_exp: Slice, bounds: str
    ):
        """The repr of a VSubset carries its bounds, its shape and the id of its VArray."""
        vsubset = inserted_varray[index_exp]
        assert repr(vsubset) == f"VSubset(bounds={bounds}, shape={vsubset.shape}, array={inserted_varray.id})"

    @pytest.mark.parametrize(
        ("index_exp", "bounds"),
        [(0, "[0]"), ((slice(0, 2), 1), "[0:2, 1]"), ((slice(None), slice(None, None, 2)), "[:, ::2]")],
    )
    def test_str_is_the_varray_with_the_bounds(self, inserted_varray: VArray, index_exp: Slice, bounds: str):
        """The str of a VSubset is the str of its VArray followed by the bounds."""
        assert str(inserted_varray[index_exp]) == f"{inserted_varray!s}{bounds}"

    def test_vsubset_update_and_read_data(self, varray: VArray):
        """Test vsubset update and read methods."""
        find = varray._VArray__collection.filter({"id": varray.id})  # type: ignore[attr-defined]
        array = find.first()
        assert array is None
        varray._adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        array = find.first()
        assert array is not None
        data = np.ones(shape=varray.shape, dtype=varray.dtype)
        vsubset: VSubset = varray[:]
        vsubset.update(data)
        result = vsubset.read()
        assert data.tolist() == result.tolist()

    @pytest.mark.parametrize(
        "index_exp", [np.index_exp[:], np.index_exp[0], np.index_exp[1:3, 1:3], np.index_exp[0, 0]]
    )
    def test_vsubset_update_with_scalar_fills_subset(self, varray: VArray, index_exp: Slice):
        """Tests if a scalar fills the whole VSubset, as it does for an Array subset."""
        varray._adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        vsubset: VSubset = varray[index_exp]
        vsubset.update(5)
        result = vsubset.read()
        assert np.all(np.asarray(result) == 5)
        assert np.asarray(result).shape == vsubset.shape

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_update_vsubset_raises_on_no_data(self, varray_collection: Collection, index_exp: Slice):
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
    def test_clear_vsubset(self, varray_collection: Collection, array_data: np.ndarray, index_exp: Slice):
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
            ArrayPosition((0, 0), (slice(None, None), slice(None, None)), (slice(0, 2), slice(0, 2))),
            ArrayPosition((0, 1), (slice(None, None), slice(None, None)), (slice(0, 2), slice(2, 4))),
            ArrayPosition((0, 2), (slice(None, None), slice(None, None)), (slice(0, 2), slice(4, 6))),
            ArrayPosition((1, 0), (slice(None, None), slice(None, None)), (slice(2, 4), slice(0, 2))),
            ArrayPosition((1, 1), (slice(None, None), slice(None, None)), (slice(2, 4), slice(2, 4))),
            ArrayPosition((1, 2), (slice(None, None), slice(None, None)), (slice(2, 4), slice(4, 6))),
            ArrayPosition((2, 0), (slice(None, None), slice(None, None)), (slice(4, 6), slice(0, 2))),
            ArrayPosition((2, 1), (slice(None, None), slice(None, None)), (slice(4, 6), slice(2, 4))),
            ArrayPosition((2, 2), (slice(None, None), slice(None, None)), (slice(4, 6), slice(4, 6))),
        ]
        # Check half:
        assert varray[:3, :]._VSubset__arrays == [
            ArrayPosition((0, 0), (slice(None, None), slice(None, None)), (slice(0, 2), slice(0, 2))),
            ArrayPosition((0, 1), (slice(None, None), slice(None, None)), (slice(0, 2), slice(2, 4))),
            ArrayPosition((0, 2), (slice(None, None), slice(None, None)), (slice(0, 2), slice(4, 6))),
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
            ArrayPosition((1, 1), (slice(None, None), slice(None, None)), (slice(1, 3), slice(1, 3))),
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
        data = np.arange(6 * 6 * 6).astype(np.int8).reshape((6, 6, 6))  # wraps past 127 like numpy 1 did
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

    def test_update_reports_the_exceptions_of_its_array_workers(self, inserted_varray: VArray, mocker: MockerFixture):
        """Every Array is written by a worker; the failures of the workers are collected into one error."""
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=OSError("disk full"))
        subset = inserted_varray[:]
        with pytest.raises(DekerVSubsetError) as info:
            subset.update(np.zeros(subset.shape))
        error = info.value
        arrays = len(subset._VSubset__arrays)
        assert (
            error.message == f"{subset!s} is written partly: {arrays} of {arrays} Arrays failed, the others are written"
        )
        assert len(error.exceptions) == arrays
        assert all(text.startswith("OSError('disk full')") for text in error.exceptions)
        assert all("Traceback" in text for text in error.exceptions)
        assert "1) OSError('disk full')" in str(error)

    def test_update_raises_the_lock_error_when_every_failure_is_a_lock(
        self, inserted_varray: VArray, mocker: MockerFixture
    ):
        """When every failed Array failed on its lock, the write raises DekerLockError: it can simply be repeated."""
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=DekerLockError("held by a writer"))
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        with pytest.raises(DekerLockError) as info:
            subset.update(np.zeros(subset.shape))
        assert not isinstance(info.value, DekerVSubsetError)
        assert f"{subset!s} is written partly: {arrays} of {arrays} Arrays were not released in time" in str(info.value)
        assert "held by a writer" in str(info.value)

    def test_update_reports_a_lock_error_among_other_failures_as_a_group(
        self, inserted_varray: VArray, mocker: MockerFixture
    ):
        """A lock error next to another failure is not retryable as a whole: the group is raised, with both."""
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failures = [DekerLockError("held by a writer")] + [OSError("disk full")] * (arrays - 1)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failures)
        with pytest.raises(DekerVSubsetError) as info:
            subset.update(np.zeros(subset.shape))
        assert len(info.value.exceptions) == arrays
        assert any(text.startswith("DekerLockError('held by a writer')") for text in info.value.exceptions)
        assert any(text.startswith("OSError('disk full')") for text in info.value.exceptions)

    @pytest.mark.parametrize(
        "others",
        [
            pytest.param(None, id="every-array-critical"),
            pytest.param(OSError("disk full"), id="among-other-failures"),
            pytest.param(DekerLockError("held by a writer"), id="among-lock-errors"),
            pytest.param(DekerInstanceNotExistsError("gone"), id="among-missing-arrays"),
            pytest.param(TokenCancelledError("cancelled", SimpleToken()), id="among-cancelled-arrays"),
        ],
    )
    def test_update_lets_the_critical_error_through(
        self, inserted_varray: VArray, mocker: MockerFixture, others: Exception | None
    ):
        """The collections directory of the storage is gone: the write raises the critical error itself, never folded
        into the partial write or any other error, whatever the other Arrays met.
        """
        adapter = inserted_varray._VArray__array_adapter
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        critical = DekerCriticalError("Storage directory /nowhere doesn't exist")
        failures = [critical] * arrays if others is None else [critical] + [others] * (arrays - 1)
        update = mocker.patch.object(adapter, "update", side_effect=failures)
        with pytest.raises(DekerCriticalError) as info:
            subset.update(np.zeros(subset.shape))
        assert info.value is critical
        assert update.call_count == arrays  # every Array is waited for before the error is raised

    def test_update_without_a_critical_error_keeps_the_partial_write(
        self, inserted_varray: VArray, mocker: MockerFixture
    ):
        """No critical error among the failures: the write is reported as partial, as before."""
        adapter = inserted_varray._VArray__array_adapter
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        mocker.patch.object(adapter, "update", side_effect=[OSError("disk full")] * arrays)
        with pytest.raises(DekerVSubsetError) as info:
            subset.update(np.zeros(subset.shape))
        assert not isinstance(info.value, DekerCriticalError)
        assert len(info.value.exceptions) == arrays


class TestVSubsetWriteErrors:
    """The errors of the failed Arrays of a VArray write are kept in the error raised, in the order of the Arrays."""

    @staticmethod
    def positions(subset: VSubset) -> list[tuple[int, ...]]:
        """Give the positions of the Arrays of a write, in their order.

        :param subset: the subset written
        :returns: the positions
        """
        return [position.vposition for position in subset._VSubset__arrays]

    def test_group_holds_the_errors_of_the_arrays_in_the_order_of_their_positions(
        self, inserted_varray: VArray, mocker: MockerFixture
    ):
        subset = inserted_varray[:]
        positions = self.positions(subset)
        assert len(positions) > 3
        # given out of the order of the positions: the group follows the positions, not the dict
        errors = {position: OSError(f"disk full at {position}") for position in (positions[2], positions[0])}
        errors[positions[-1]] = DekerArrayError(f"broken at {positions[-1]}")
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=FailAt(errors))
        expected = [errors[position] for position in positions if position in errors]
        with pytest.raises(DekerVSubsetError) as info:
            subset.update(np.zeros(subset.shape))
        group = info.value
        assert type(group) is DekerVSubsetError
        assert type(group.errors) is tuple
        assert len(group.errors) == 3
        assert all(kept is error for kept, error in zip(group.errors, expected, strict=True))
        assert [text.partition("\n")[0] for text in group.exceptions] == [repr(error) for error in expected]
        assert (
            group.message
            == f"{subset!s} is written partly: 3 of {len(positions)} Arrays failed, the others are written"
        )
        assert str(group).startswith(f"{group.message}; exceptions:\n\n1) {expected[0]!r}\n")

    @pytest.mark.parametrize("held", [1, 0], ids=["some-arrays-held", "every-array-held"])
    def test_lock_error_holds_the_lock_errors_of_the_arrays(
        self, inserted_varray: VArray, mocker: MockerFixture, held: int
    ):
        """Every failed Array was not released in time: DekerLockError as before, with the lock errors inside."""
        subset = inserted_varray[:]
        positions = self.positions(subset)
        failed = positions[held:]
        errors = {position: DekerLockError(f"held {position}") for position in reversed(failed)}
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=FailAt(errors))
        expected = [errors[position] for position in failed]
        with pytest.raises(DekerLockError) as info:
            subset.update(np.zeros(subset.shape))
        error = info.value
        assert type(error) is DekerLockError
        assert type(error.errors) is tuple
        assert all(kept is lock for kept, lock in zip(error.errors, expected, strict=True))
        assert str(error) == (
            f"{subset!s} is written partly: {len(failed)} of {len(positions)} Arrays were not released in time, "
            f"the others are written; repeat the write: {'; '.join(str(lock) for lock in expected)}"
        )
        assert error.args == (str(error),)

    def test_locks_among_other_failures_are_one_group_with_every_error(
        self, inserted_varray: VArray, mocker: MockerFixture
    ):
        """A lock error next to another failure: one group, the lock error inside as it is, no group of the locks."""
        subset = inserted_varray[:]
        positions = self.positions(subset)
        lock, other = DekerLockError("held by a writer"), OSError("disk full")
        mocker.patch.object(
            VSubset, "_VSubset__update_array_data", side_effect=FailAt({positions[1]: other, positions[0]: lock})
        )
        with pytest.raises(DekerVSubsetError) as info:
            subset.update(np.zeros(subset.shape))
        group = info.value
        assert len(group.errors) == 2
        assert group.errors[0] is lock
        assert group.errors[1] is other
        assert lock.errors == ()


def array_main_file(array) -> Path:
    """Main file of an Array.

    :param array: Array of a VArray
    :returns: path to the hdf5 file of the Array
    """
    adapter = array._adapter
    return get_main_path(array.id, adapter.collection_path / adapter.data_dir) / (array.id + adapter.file_ext)


def is_free(path: Path) -> bool:
    """Tell whether a file can be taken exclusively right now.

    :param path: path to the file
    :returns: ``True`` if nobody holds the file
    """
    flock = Flock(path)
    try:
        flock.acquire()
    except DekerLockError:
        return False
    flock.release()
    return True


class HeldStorageCall:
    """Replacement of a storage adapter method that records what is held while it runs and waits to be let go.

    :param original: the replaced bound method
    :param files: main files of the Arrays, by their v_position in the vgrid
    """

    def __init__(self, original, files: dict[tuple[int, ...], Path]) -> None:
        self.original = original
        self.files = files
        self.inside = Event()
        self.go = Event()
        self.free: dict[tuple[int, ...], bool] = {}
        self.lock_files: list[str] = []

    def __call__(self, path: Path, *args, **kwargs):
        if not self.inside.is_set():
            self.free = {vpos: is_free(file) for vpos, file in self.files.items()}
            self.lock_files = sorted(str(file.name) for file in path.parent.rglob("*lock"))
            self.inside.set()
            assert self.go.wait(10)
        return self.original(path, *args, **kwargs)


class TestFindArray:
    """A VSubset finds the Arrays of its VArray by their position in the vgrid, without reading their metadata."""

    @pytest.fixture
    def held_array(self, inserted_varray: VArray) -> Iterator[tuple[tuple[int, ...], Flock]]:
        """Holds the first Array as a writer of another process does; the Array is released afterwards."""
        subset = inserted_varray[:]
        vpos = subset._VSubset__arrays[0].vposition
        array = subset._create_array_from_vposition(vpos)
        with Flock(array_main_file(array)) as flock:
            yield vpos, flock

    def test_find_array_does_not_read_the_metadata(self, inserted_varray: VArray, mocker: MockerFixture):
        subset = inserted_varray[:]
        adapter = subset._VSubset__array_adapter
        read_meta = mocker.spy(adapter, "read_meta")
        storage_read_meta = mocker.spy(adapter.storage_adapter, "read_meta")
        array = subset._create_array_from_vposition(subset._VSubset__arrays[0].vposition)
        assert array is not None
        assert read_meta.call_count == 0
        assert storage_read_meta.call_count == 0

    def test_found_array_equals_the_one_built_from_the_metadata(self, inserted_varray: VArray):
        """The Array built from the VArray has the id, the attributes and the dimensions of the one on disk."""
        subset = inserted_varray[:]
        vpos = subset._VSubset__arrays[-1].vposition
        array = subset._create_array_from_vposition(vpos)
        from_meta = inserted_varray._VArray__collection.arrays.filter(
            {"vid": inserted_varray.id, "v_position": vpos}
        ).last()
        assert array is not None and from_meta is not None
        assert array.as_dict == from_meta.as_dict
        assert array._vid == inserted_varray.id
        assert array._v_position == vpos

    def test_found_array_of_a_timed_varray_gets_its_time_attributes(self, inserted_varray_with_attributes: VArray):
        """The start of the time dimension of an inner Array is computed from the position, as on creation."""
        subset = inserted_varray_with_attributes[:]
        vpos = subset._VSubset__arrays[-1].vposition
        array = subset._create_array_from_vposition(vpos)
        from_meta = inserted_varray_with_attributes._VArray__collection.arrays.filter(
            {"vid": inserted_varray_with_attributes.id, "v_position": vpos}
        ).last()
        assert array is not None and from_meta is not None
        assert array.custom_attributes == from_meta.custom_attributes
        assert [d.as_dict for d in array.dimensions] == [d.as_dict for d in from_meta.dimensions]

    def test_find_array_returns_none_for_a_missing_position(self, varray_collection: Collection):
        varray = varray_collection.create()
        try:
            subset = varray[:]
            assert subset._create_array_from_vposition(subset._VSubset__arrays[0].vposition) is None
        finally:
            varray.delete()

    def test_find_array_ignores_a_writer_of_another_process(self, inserted_varray: VArray, held_array):
        """The search does not touch the file, so a writer holding the Array does not stop it."""
        vpos, _ = held_array
        subset = inserted_varray[:]
        array = subset._create_array_from_vposition(vpos)
        assert array is not None
        assert array._v_position == vpos

    def test_update_waits_for_the_writer_of_another_process_to_leave(self, inserted_varray: VArray, held_array):
        """The write lock of the Array waits for the writer, and the data is written once it leaves."""
        vpos, flock = held_array
        data = np.full(inserted_varray.shape, 7, dtype=inserted_varray.dtype)
        with ThreadPoolExecutor(1) as executor:
            writing = executor.submit(inserted_varray[:].update, data)
            time.sleep(0.5)
            assert not writing.done()
            flock.release()
            writing.result(timeout=30)
        assert (inserted_varray[:].read() == data).all()

    def test_update_times_out_on_an_array_held_by_another_writer(self, inserted_varray: VArray, held_array):
        """When the writer does not leave in time, that Array fails and the error names the lock."""
        vpos, _ = held_array
        subset = inserted_varray[:]
        config = subset._VSubset__adapter.ctx.config
        timeout, interval = config.write_lock_timeout, config.write_lock_check_interval
        config.write_lock_timeout, config.write_lock_check_interval = 1, 1
        try:
            started = time.monotonic()
            with pytest.raises(DekerLockError) as info:
                subset.update(np.ones(inserted_varray.shape, dtype=inserted_varray.dtype))
            assert time.monotonic() - started >= 1
            assert f"1 of {len(subset._VSubset__arrays)} Arrays were not released in time" in str(info.value)
            assert not isinstance(info.value, DekerVSubsetError)
        finally:
            config.write_lock_timeout, config.write_lock_check_interval = timeout, interval


@pytest.mark.timeout(60)
class TestVSubsetWritesArrayByArray:
    """A VArray write holds each Array only while it is written and leaves no files behind."""

    @pytest.fixture
    def files(self, inserted_varray: VArray) -> dict[tuple[int, ...], Path]:
        """Main files of the Arrays by their v_position in the vgrid."""
        subset = inserted_varray[:]
        return {
            position.vposition: array_main_file(subset._create_array_from_vposition(position.vposition))
            for position in subset._VSubset__arrays
        }

    @pytest.mark.parametrize("method", ["update_data", "clear_data"])
    def test_only_the_written_array_is_held(
        self, inserted_varray: VArray, files: dict[tuple[int, ...], Path], mocker: MockerFixture, method: str
    ):
        """While an Array is written, that Array is held exclusively, the other Arrays are free, no file is made."""
        storage = inserted_varray._VArray__array_adapter.storage_adapter
        held = HeldStorageCall(getattr(storage, method), files)
        mocker.patch.object(storage, method, held)
        subset = inserted_varray[0:2, 0:2, 0:2]  # one Array: (0, 0, 0)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(subset.update, 1.0) if method == "update_data" else pool.submit(subset.clear)
            assert held.inside.wait(10)
            assert held.free == {vpos: vpos != (0, 0, 0) for vpos in files}
            assert held.lock_files == []
            held.go.set()
            assert future.result(timeout=10) is None
        assert all(is_free(file) for file in files.values())

    def test_update_leaves_no_files_behind(self, inserted_varray: VArray, files: dict[tuple[int, ...], Path]):
        """A VArray write touches nothing but the files of its Arrays."""
        collection_path = inserted_varray._VArray__collection.path
        before = sorted(collection_path.rglob("*"))
        inserted_varray[:].update(2.0)
        assert sorted(collection_path.rglob("*")) == before
        assert all(is_free(file) for file in files.values())
        assert np.all(inserted_varray[:].read() == 2.0)

    def test_writers_of_one_array_queue_on_it(
        self,
        inserted_varray: VArray,
        array_data: np.ndarray,
        files: dict[tuple[int, ...], Path],
        mocker: MockerFixture,
    ):
        """Two threads writing different parts of one Array wait for each other; both parts land."""
        storage = inserted_varray._VArray__array_adapter.storage_adapter
        held = HeldStorageCall(storage.update_data, files)
        mocker.patch.object(storage, "update_data", held)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(inserted_varray[0:2, 0:5, 0:5].update, 1.0)
            assert held.inside.wait(10)
            second = pool.submit(inserted_varray[2:5, 0:5, 0:5].update, 2.0)
            with pytest.raises(FutureTimeoutError):
                second.result(timeout=0.5)  # the Array is held by the first writer
            held.go.set()
            assert first.result(timeout=10) is None
            assert second.result(timeout=10) is None
        data = inserted_varray[:].read()
        assert np.all(data[0:2, 0:5, 0:5] == 1.0)
        assert np.all(data[2:5, 0:5, 0:5] == 2.0)
        assert np.array_equal(data[5:, :, :], array_data[5:, :, :])  # the other Arrays are untouched


class TestSplitAxis:
    """Parts of the Arrays a subset bound selects along one axis, with their slices of the subset data."""

    @pytest.mark.parametrize(
        ("bound", "size", "array_size", "expected"),
        [
            # whole axis of 3 Arrays of 2 cells: a whole Array is the plain slice(None, None)
            (
                slice(None),
                6,
                2,
                [
                    (0, slice(None, None), slice(0, 2)),
                    (1, slice(None, None), slice(2, 4)),
                    (2, slice(None, None), slice(4, 6)),
                ],
            ),
            # the second Array is cut
            (slice(0, 3), 6, 2, [(0, slice(None, None), slice(0, 2)), (1, slice(0, 1), slice(2, 3))]),
            # the first Array is skipped, the last one is cut
            (slice(2, 5), 6, 2, [(1, slice(None, None), slice(0, 2)), (2, slice(0, 1), slice(2, 3))]),
            # negative bounds are resolved against the axis
            (slice(-4, -1), 6, 2, [(1, slice(None, None), slice(0, 2)), (2, slice(0, 1), slice(2, 3))]),
            # one Array for the whole axis
            (slice(None), 6, 6, [(0, slice(None, None), slice(0, 6))]),
            # a step inside the Arrays: every other cell, the phase carries over the Array border
            (
                slice(None, None, 2),
                6,
                2,
                [(0, slice(0, 1, 2), slice(0, 1)), (1, slice(0, 1, 2), slice(1, 2)), (2, slice(0, 1, 2), slice(2, 3))],
            ),
            (
                slice(1, None, 2),
                6,
                2,
                [(0, slice(1, 2, 2), slice(0, 1)), (1, slice(1, 2, 2), slice(1, 2)), (2, slice(1, 2, 2), slice(2, 3))],
            ),
            # a step that does not divide the Array size: the first cell of an Array depends on the phase
            (
                slice(None, None, 3),
                10,
                4,
                [(0, slice(0, 4, 3), slice(0, 2)), (1, slice(2, 3, 3), slice(2, 3)), (2, slice(1, 2, 3), slice(3, 4))],
            ),
            # a step larger than an Array jumps over Arrays
            (
                slice(None, None, 5),
                12,
                2,
                [(0, slice(0, 1, 5), slice(0, 1)), (2, slice(1, 2, 5), slice(1, 2)), (5, slice(0, 1, 5), slice(2, 3))],
            ),
            # a step larger than the axis selects the first cell only
            (slice(None, None, 100), 12, 4, [(0, slice(0, 1, 100), slice(0, 1))]),
            # start inside an Array with a step
            (slice(5, 12, 4), 12, 4, [(1, slice(1, 2, 4), slice(0, 1)), (2, slice(1, 2, 4), slice(1, 2))]),
            # integers drop the axis
            (0, 6, 2, [(0, 0, None)]),
            (3, 6, 2, [(1, 1, None)]),
            (-1, 6, 2, [(2, 1, None)]),
        ],
    )
    def test_parts_follow_the_selected_positions(self, bound, size, array_size, expected):
        """Tests if the parts walk the selected positions Array by Array and their data slices continue each other."""
        assert _split_axis(bound, size, array_size) == [_ArrayBounds(*part) for part in expected]

    @pytest.mark.parametrize(
        ("size", "array_size"),
        [(6, 1), (6, 2), (6, 3), (6, 6), (7, 1), (7, 7), (12, 1), (12, 3), (12, 4), (24, 2), (24, 6), (24, 24)],
    )
    @pytest.mark.parametrize(
        "bound",
        [
            slice(None),
            slice(1, None),
            slice(None, -1),
            slice(2, 5),
            slice(None, None, 2),
            slice(1, None, 3),
            slice(None, None, 5),
            slice(None, None, 7),
            slice(3, 20, 4),
        ],
    )
    def test_parts_cover_the_selection_exactly(self, bound, size, array_size):
        """Tests if the cells of the parts are exactly the selected cells, in order, whatever the Arrays."""
        axis = np.arange(size)
        expected = axis[bound]
        collected = []
        for part in _split_axis(bound, size, array_size):
            piece = axis[part.position * array_size : (part.position + 1) * array_size]
            cells = piece[part.bounds]
            assert part.data_slice is not None
            assert part.data_slice == slice(len(collected), len(collected) + len(cells))
            collected.extend(cells)
        assert collected == expected.tolist()

    def test_negative_step_is_rejected(self):
        with pytest.raises(DekerVSubsetError):
            _split_axis(slice(None, None, -1), 6, 2)


class TestArrayPositions:
    """Arrays a subset covers, with their bounds and data slices, for several axes."""

    @pytest.mark.parametrize(
        ("bounds", "shape", "arrays_shape", "expected"),
        [
            # 2 dimensions, 4 whole Arrays of 5x5
            (
                (slice(None), slice(None)),
                (10, 10),
                (5, 5),
                [
                    ((0, 0), (slice(None, None), slice(None, None)), (slice(0, 5), slice(0, 5))),
                    ((0, 1), (slice(None, None), slice(None, None)), (slice(0, 5), slice(5, 10))),
                    ((1, 0), (slice(None, None), slice(None, None)), (slice(5, 10), slice(0, 5))),
                    ((1, 1), (slice(None, None), slice(None, None)), (slice(5, 10), slice(5, 10))),
                ],
            ),
            # the subset [0:7, 2:8] cuts every Array
            (
                (slice(0, 7), slice(2, 8)),
                (10, 10),
                (5, 5),
                [
                    ((0, 0), (slice(None, None), slice(2, 5)), (slice(0, 5), slice(0, 3))),
                    ((0, 1), (slice(None, None), slice(0, 3)), (slice(0, 5), slice(3, 6))),
                    ((1, 0), (slice(0, 2), slice(2, 5)), (slice(5, 7), slice(0, 3))),
                    ((1, 1), (slice(0, 2), slice(0, 3)), (slice(5, 7), slice(3, 6))),
                ],
            ),
            # an integer index drops its axis from the data slices and selects one row of Arrays
            (
                (7, slice(None)),
                (10, 10),
                (5, 5),
                [((1, 0), (2, slice(None, None)), (slice(0, 5),)), ((1, 1), (2, slice(None, None)), (slice(5, 10),))],
            ),
            # a step jumping over the second Array of the first axis
            (
                (slice(None, None, 6), slice(None, None, 3)),
                (12, 6),
                (4, 3),
                [
                    ((0, 0), (slice(0, 1, 6), slice(0, 1, 3)), (slice(0, 1), slice(0, 1))),
                    ((0, 1), (slice(0, 1, 6), slice(0, 1, 3)), (slice(0, 1), slice(1, 2))),
                    ((1, 0), (slice(2, 3, 6), slice(0, 1, 3)), (slice(1, 2), slice(0, 1))),
                    ((1, 1), (slice(2, 3, 6), slice(0, 1, 3)), (slice(1, 2), slice(1, 2))),
                ],
            ),
        ],
    )
    def test_arrays_with_bounds_and_data_slices(self, bounds, shape, arrays_shape, expected):
        positions = _array_positions(bounds, shape, arrays_shape)
        assert [tuple(position) for position in positions] == expected

    @pytest.mark.parametrize(
        ("shape", "arrays_shape"),
        [((12,), (4,)), ((12, 10), (4, 5)), ((12, 10, 8), (4, 2, 4)), ((6, 5, 4, 6), (2, 1, 2, 3))],
        ids=["1d", "2d", "3d", "4d"],
    )
    def test_arrays_assemble_the_numpy_selection(self, shape, arrays_shape):
        """Tests if the data slices of the Arrays assemble the numpy selection of a stepped expression."""
        data = np.arange(np.prod(shape)).reshape(shape)
        ndim = len(shape)
        for index_exp in STEPPED_INDEX_EXPS[ndim]:
            forward, flipped = positive_bounds(shape, index_exp)
            expected = data[forward]
            assembled = np.empty(expected.shape, dtype=data.dtype)
            for vposition, bounds, data_slice in _array_positions(forward, shape, arrays_shape):
                piece = data[tuple(slice(p * t, (p + 1) * t) for p, t in zip(vposition, arrays_shape))]
                assembled[data_slice] = piece[bounds]
            assert np.array_equal(assembled, expected), index_exp
            assert np.array_equal(np.flip(assembled, flipped), data[index_exp]), index_exp


class TestVSubsetArrayWorkers:
    """Methods that read, update and clear one inner Array of the subset."""

    @pytest.mark.parametrize("index_exp", [np.index_exp[:], np.index_exp[0:5, 0:5, 0:5], np.index_exp[7, 1:3, :]])
    def test_read_array_data_of_existing_arrays(
        self, inserted_varray: VArray, array_data: np.ndarray, index_exp: Slice
    ):
        """Tests if every Array of a written VArray is read with its slice of the subset data."""
        vsubset: VSubset = inserted_varray[index_exp]
        expected = array_data[index_exp]
        for array_pos in vsubset._VSubset__arrays:
            data_slice, data = vsubset._VSubset__read_array_data(array_pos, timeout=Sentinel, token=DefaultToken())
            assert data_slice == array_pos.data_slice
            assert np.array_equal(np.asarray(data), np.asarray(expected)[data_slice])

    @pytest.mark.parametrize("index_exp", [np.index_exp[:], np.index_exp[0:5, 0:5, 0:5], np.index_exp[2, 3:9, 1]])
    def test_read_array_data_of_missing_arrays(self, varray: VArray, index_exp: Slice):
        """Tests if a missing Array is read as its fill value with the shape of its bounds."""
        varray._adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        vsubset: VSubset = varray[index_exp]
        for array_pos in vsubset._VSubset__arrays:
            data_slice, data = vsubset._VSubset__read_array_data(array_pos, timeout=Sentinel, token=DefaultToken())
            assert data_slice == array_pos.data_slice
            assert np.all(np.isnan(data))
            assert np.asarray(data).shape == np.asarray(np.empty(varray.arrays_shape)[array_pos.bounds]).shape

    @pytest.mark.parametrize("bounds", [(99, 0, 0), (0, 99, 0), (0, 0, -99)])
    def test_read_array_data_raises_on_wrong_bounds(self, inserted_varray: VArray, bounds: tuple):
        """Tests if an index outside the Array is rejected."""
        vsubset: VSubset = inserted_varray[:]
        array_pos = vsubset._VSubset__arrays[0]
        wrong = ArrayPosition(array_pos.vposition, bounds, array_pos.data_slice)
        with pytest.raises(IndexError):
            vsubset._VSubset__read_array_data(wrong, timeout=Sentinel, token=DefaultToken())

    def test_update_array_data_creates_missing_array(self, varray: VArray):
        """Tests if updating a missing Array creates it with the data."""
        varray._adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        vsubset: VSubset = varray[:]
        array_pos = vsubset._VSubset__arrays[0]
        assert vsubset._create_array_from_vposition(array_pos.vposition) is None
        data = np.full(varray.arrays_shape, 7.0, dtype=varray.dtype)
        vsubset._VSubset__update_array_data(
            ArrayPositionedData(array_pos.vposition, array_pos.bounds, data), timeout=Sentinel, token=DefaultToken()
        )
        array = vsubset._create_array_from_vposition(array_pos.vposition)
        assert array is not None
        assert np.array_equal(array[:].read(), data)

    def test_update_array_data_updates_existing_array(self, inserted_varray: VArray):
        """Tests if an existing Array is updated in place."""
        vsubset: VSubset = inserted_varray[:]
        array_pos = vsubset._VSubset__arrays[-1]
        data = np.full(inserted_varray.arrays_shape, -1.0, dtype=inserted_varray.dtype)
        vsubset._VSubset__update_array_data(
            ArrayPositionedData(array_pos.vposition, array_pos.bounds, data), timeout=Sentinel, token=DefaultToken()
        )
        array = vsubset._create_array_from_vposition(array_pos.vposition)
        assert np.array_equal(array[:].read(), data)

    @pytest.mark.parametrize(
        ("dimensions", "vgrid", "time_index"),
        [
            # 1D: the time axis is the only one
            ([("t", 6)], (3,), 0),
            # 2D: time first / time last, split along time only, along the other axis only, along both
            ([("t", 8), ("x", 4)], (4, 1), 0),
            ([("x", 4), ("t", 8)], (1, 4), 1),
            ([("x", 6), ("t", 6)], (3, 1), 1),
            ([("x", 6), ("t", 6)], (2, 3), 1),
            # 3D: time in the middle, uneven splits
            ([("x", 4), ("t", 12), ("y", 6)], (2, 4, 3), 1),
            ([("x", 4), ("t", 12), ("y", 6)], (1, 6, 1), 1),
            ([("x", 9), ("t", 10), ("y", 4)], (3, 5, 2), 1),
            # 4D: time last
            ([("a", 4), ("b", 4), ("c", 2), ("t", 8)], (2, 2, 1, 4), 3),
        ],
    )
    def test_update_array_data_sets_time_attribute_of_new_arrays(self, client: Client, dimensions, vgrid, time_index):
        """Tests if every new Array starts where its first cell is on the VArray time axis.

        The Array attribute is ``start + step * array_size * position``, so an Array's own time axis
        is the matching piece of the VArray time axis, whatever the number of dimensions and the grid.
        """
        step = timedelta(hours=1)
        schema = VArraySchema(
            dtype=float,
            dimensions=[
                TimeDimensionSchema(name=name, size=size, start_value="$start", step=step)
                if i == time_index
                else DimensionSchema(name=name, size=size)
                for i, (name, size) in enumerate(dimensions)
            ],
            vgrid=vgrid,
            attributes=[AttributeSchema(name="start", dtype=datetime, primary=False)],
        )
        collection = client.create_collection(f"arrays_time_{len(dimensions)}d_{'_'.join(map(str, vgrid))}", schema)
        try:
            start = datetime(2024, 1, 1, tzinfo=timezone.utc)
            varray = collection.create(custom_attributes={"start": start})
            vsubset: VSubset = varray[:]
            array_size = varray.arrays_shape[time_index]
            assert len(vsubset._VSubset__arrays) == np.prod(vgrid)
            for array_pos in vsubset._VSubset__arrays:
                data = np.zeros(varray.arrays_shape, dtype=varray.dtype)
                vsubset._VSubset__update_array_data(
                    ArrayPositionedData(array_pos.vposition, array_pos.bounds, data),
                    timeout=Sentinel,
                    token=DefaultToken(),
                )
                array = vsubset._create_array_from_vposition(array_pos.vposition)
                expected = start + step * array_size * array_pos.vposition[time_index]
                assert array.custom_attributes["parent.start"] == expected
                assert array.dimensions[time_index].start_value == expected
        finally:
            collection.delete()

    @pytest.mark.parametrize(
        ("dimensions", "vgrid", "time_index"),
        [
            ([("t", 6)], (3,), 0),
            ([("t", 8), ("x", 4)], (4, 2), 0),
            ([("x", 6), ("t", 6)], (2, 3), 1),
            ([("x", 4), ("t", 12), ("y", 6)], (2, 4, 3), 1),
            ([("a", 4), ("b", 4), ("c", 2), ("t", 8)], (2, 2, 1, 4), 3),
        ],
    )
    def test_arrays_time_axes_match_the_varray_time_axis(self, client: Client, dimensions, vgrid, time_index):
        """Tests if the time axis of every Array, read as an Array, is the matching piece of the VArray time axis."""
        step = timedelta(minutes=30)
        schema = VArraySchema(
            dtype=float,
            dimensions=[
                TimeDimensionSchema(name=name, size=size, start_value="$start", step=step)
                if i == time_index
                else DimensionSchema(name=name, size=size)
                for i, (name, size) in enumerate(dimensions)
            ],
            vgrid=vgrid,
            attributes=[AttributeSchema(name="start", dtype=datetime, primary=False)],
        )
        collection = client.create_collection(f"arrays_axis_{len(dimensions)}d_{'_'.join(map(str, vgrid))}", schema)
        try:
            varray = collection.create(custom_attributes={"start": datetime(2024, 6, 1, tzinfo=timezone.utc)})
            varray[:].update(np.zeros(varray.shape, dtype=varray.dtype))
            time_name = dimensions[time_index][0]
            varray_axis = varray[:].describe()[time_name]
            array_size = varray.arrays_shape[time_index]
            arrays = [array for array in collection.arrays if array._vid == varray.id]
            assert len(arrays) == np.prod(vgrid)
            for array in arrays:
                position = array.primary_attributes["v_position"][time_index]
                first_cell = position * array_size
                assert array[:].describe()[time_name] == varray_axis[first_cell : first_cell + array_size]
        finally:
            collection.delete()

    @pytest.mark.parametrize(
        ("data", "error"),
        [
            (np.zeros((2, 2, 2)), DekerIndexError),  # wrong shape
            (np.zeros((5, 5, 5), dtype=np.int8), DekerArrayError),  # wrong dtype
            ("text", DekerArrayError),  # not an array at all
        ],
    )
    def test_update_array_data_raises_on_wrong_data(self, inserted_varray: VArray, data, error):
        """Tests if data that does not fit the Array is rejected."""
        vsubset: VSubset = inserted_varray[:]
        array_pos = vsubset._VSubset__arrays[0]
        with pytest.raises(error):
            vsubset._VSubset__update_array_data(
                ArrayPositionedData(array_pos.vposition, array_pos.bounds, data), timeout=Sentinel, token=DefaultToken()
            )

    def test_clear_array_deletes_fully_covered_array(self, inserted_varray: VArray, mocker: MockerFixture):
        """Tests if an Array fully covered by the subset is moved to the trash; the trash is not emptied here."""
        vsubset: VSubset = inserted_varray[:]
        array_pos = vsubset._VSubset__arrays[0]
        trash = Path(inserted_varray._adapter.uri.path) / inserted_varray._adapter.ctx.config.trash_directory
        empty = mocker.spy(deker_local_adapters.mixin, "empty_trash_directory")
        vsubset._VSubset__clear_array(array_pos, timeout=Sentinel, token=DefaultToken())
        assert vsubset._create_array_from_vposition(array_pos.vposition) is None
        empty.assert_not_called()
        assert len(list(trash.iterdir())) == 2  # its main file and its symlink; emptied by the deletion of the VArray

    @pytest.mark.timeout(60)
    def test_clear_moves_the_covered_arrays_without_waiting_and_empties_the_trash_once(
        self, inserted_varray: VArray, array_data: np.ndarray, mocker: MockerFixture
    ):
        """The subset covers the first Array entirely, a writer holds it; its neighbour on the last axis partly."""
        adapter = inserted_varray._VArray__array_adapter
        trash = Path(adapter.uri.path) / adapter.ctx.config.trash_directory
        x, y, z = inserted_varray.arrays_shape
        subset: VSubset = inserted_varray[0:x, 0:y, 0 : z + 1]
        covered = subset._create_array_from_vposition((0, 0, 0))
        empty = mocker.spy(deker_local_adapters.mixin, "empty_trash_directory")
        with Flock(adapter._get_main_path_to_file(covered)):
            start = time.monotonic()
            assert subset.clear() is None
            assert time.monotonic() - start < 0.5
        empty.assert_called_once_with(trash, background=False, logger=adapter.logger)
        assert subset._create_array_from_vposition((0, 0, 0)) is None
        neighbour = subset._create_array_from_vposition((0, 0, 1))
        read = neighbour[:].read()
        assert np.isnan(read[:, :, 0]).all()
        assert np.array_equal(read[:, :, 1:], array_data[0:x, 0:y, z + 1 : 2 * z])
        assert list(trash.iterdir()) == []

    def test_clear_of_partly_covered_arrays_empties_the_trash_too(self, inserted_varray: VArray, mocker: MockerFixture):
        adapter = inserted_varray._VArray__array_adapter
        empty = mocker.spy(adapter, "empty_trash")
        inserted_varray[0:2, 0:2, 0:2].clear()
        empty.assert_called_once_with(background=False)

    def test_clear_array_clears_partially_covered_array(self, inserted_varray: VArray, array_data: np.ndarray):
        """Tests if an Array partially covered by the subset is cleared only inside the bounds and kept."""
        vsubset: VSubset = inserted_varray[0:2, 0:2, 0:2]
        array_pos = vsubset._VSubset__arrays[0]
        vsubset._VSubset__clear_array(array_pos, timeout=Sentinel, token=DefaultToken())
        array = vsubset._create_array_from_vposition(array_pos.vposition)
        assert array is not None
        read = array[:].read()
        assert np.all(np.isnan(read[0:2, 0:2, 0:2]))
        assert np.array_equal(read[2:, 2:, 2:], array_data[2:5, 2:5, 2:5])

    def test_clear_array_ignores_missing_array(self, varray: VArray):
        """Tests if clearing an Array that was never written does nothing and raises nothing."""
        varray._adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        vsubset: VSubset = varray[:]
        array_pos = vsubset._VSubset__arrays[0]
        vsubset._VSubset__clear_array(array_pos, timeout=Sentinel, token=DefaultToken())
        assert vsubset._create_array_from_vposition(array_pos.vposition) is None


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
            DimensionSchema(name="y", size=721, scale=Scale(start_value=90.0, step=-0.25, name="lat")),
            DimensionSchema(name="x", size=1440, scale=Scale(start_value=-180.0, step=0.25, name="lon")),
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
            array = col.create({"pa": 1}, {"ca": 0})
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
            array = col.create({"pa": 1}, {"ca": 0})
            yield array
        finally:
            col.delete()

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_vsubset_description_on_read_xarray(self, varray_collection: Collection, index_exp: Slice):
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(6, 12)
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                            datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(6, 12)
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
                        "dt": [datetime(2023, 1, 1, tzinfo=timezone.utc) + timedelta(hours=1) * n for n in range(24)],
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
    def test_vsubset_index_description(self, not_described_varray: VArray, index_exp: Slice, expected):
        subset = not_described_varray[index_exp]
        assert subset.describe() == expected

    @pytest.mark.parametrize(
        "index_exp",
        [
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, "pcp"],
            np.index_exp[0, 0, 0, 4],
            np.index_exp[::0],
            np.index_exp[::True],
        ],
    )
    def test_not_described_subset_raises(self, not_described_varray, index_exp):
        with pytest.raises(DekerIndexError):
            assert not_described_varray[index_exp]

    @pytest.mark.parametrize(
        "index_exp",
        [
            np.index_exp[1.0, -3.5, 16.5, "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), "-3.5", 16.5, "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, "16.5", "pcp"],
            np.index_exp[datetime(2023, 1, 1, 11, 0, tzinfo=timezone.utc), -3.5, 16.5, 1.0],
            np.index_exp[0, 0, 0, 4],
            np.index_exp[::0],
            np.index_exp[::True],
        ],
    )
    def test_described_vsubset_raises(self, full_described_varray, index_exp):
        with pytest.raises(DekerIndexError):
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
            np.index_exp[::0],
            np.index_exp[::True],
        ],
    )
    def test_not_described_vsubset_raises(self, not_described_varray, index_exp):
        with pytest.raises(DekerIndexError):
            assert not_described_varray[index_exp]


@pytest.fixture
def stepped_data(stepped_varray_collection: Collection) -> np.ndarray:
    """Distinct values for every cell of the VArray of the collection."""
    shape = stepped_varray_collection.varray_schema.shape
    return np.arange(1, np.prod(shape, dtype=int) + 1, dtype=float).reshape(shape)


@pytest.fixture
def stepped_varray(stepped_varray_collection: Collection, stepped_data: np.ndarray) -> Iterator[VArray]:
    """A VArray with data in every cell."""
    varray = stepped_varray_collection.create()
    varray[:].update(stepped_data)
    try:
        yield varray
    finally:
        varray.delete()


class TestVSubsetSteps:
    """Reading, writing and clearing a stepped subset of a VArray gives exactly what numpy gives, on every grid."""

    @pytest.mark.parametrize(
        ("filled_stepped_varray", "index_exp"), varray_step_cases(), indirect=["filled_stepped_varray"]
    )
    def test_read(self, filled_stepped_varray: VArray, index_exp: Slice):
        vsubset = filled_stepped_varray[index_exp]
        expected = SteppedCollections.data(filled_stepped_varray.shape)[index_exp]
        assert vsubset.shape == expected.shape
        assert np.array_equal(vsubset.read(), expected)

    @pytest.mark.parametrize(
        ("stepped_varray_collection", "index_exp"), varray_step_cases(), indirect=["stepped_varray_collection"]
    )
    def test_update(self, stepped_varray: VArray, stepped_data: np.ndarray, index_exp: Slice):
        vsubset = stepped_varray[index_exp]
        new_data = -1.0 - np.arange(np.prod(vsubset.shape, dtype=int), dtype=float).reshape(vsubset.shape)
        expected = stepped_data.copy()
        expected[index_exp] = new_data

        vsubset.update(new_data)

        assert np.array_equal(vsubset.read(), new_data)
        assert np.array_equal(stepped_varray[:].read(), expected)

    @pytest.mark.parametrize(
        ("stepped_varray_collection", "index_exp"),
        varray_step_cases(every_grid=False),
        indirect=["stepped_varray_collection"],
    )
    def test_update_with_a_scalar(self, stepped_varray: VArray, stepped_data: np.ndarray, index_exp: Slice):
        vsubset = stepped_varray[index_exp]
        expected = stepped_data.copy()
        expected[index_exp] = -7.0

        vsubset.update(-7.0)

        assert np.array_equal(stepped_varray[:].read(), expected)

    @pytest.mark.parametrize(
        ("stepped_varray_collection", "index_exp"), varray_step_cases(), indirect=["stepped_varray_collection"]
    )
    def test_clear(self, stepped_varray: VArray, stepped_data: np.ndarray, index_exp: Slice):
        vsubset = stepped_varray[index_exp]
        expected = stepped_data.copy()
        expected[index_exp] = np.nan

        vsubset.clear()

        assert np.all(np.isnan(vsubset.read()))
        assert np.array_equal(stepped_varray[:].read(), expected, equal_nan=True)

    @pytest.mark.parametrize(
        ("stepped_varray_collection", "index_exp"), varray_step_cases(), indirect=["stepped_varray_collection"]
    )
    def test_update_into_an_empty_varray(
        self, stepped_varray_collection: Collection, stepped_data: np.ndarray, index_exp: Slice
    ):
        """Tests if a stepped write creates only the Arrays it touches and leaves the other cells empty."""
        varray = stepped_varray_collection.create()
        try:
            vsubset = varray[index_exp]
            new_data = stepped_data[index_exp]
            expected = np.full(varray.shape, np.nan)
            expected[index_exp] = new_data

            vsubset.update(new_data)

            assert np.array_equal(varray[:].read(), expected, equal_nan=True)
        finally:
            varray.delete()

    @pytest.mark.parametrize(
        ("stepped_varray_collection", "index_exp"),
        varray_step_cases(every_grid=False),
        indirect=["stepped_varray_collection"],
    )
    @pytest.mark.parametrize("as_list", [False, True], ids=["numpy", "list"])
    def test_wrong_shape_raises(self, stepped_varray: VArray, index_exp: Slice, as_list: bool):
        """Data that does not fit the subset raises ``DekerIndexError``, an ``IndexError`` too; nothing is written."""
        vsubset = stepped_varray[index_exp]
        wrong_shape = tuple(n + 1 for n in vsubset.shape)
        before = stepped_varray[:].read()
        with pytest.raises(IndexError) as error:
            vsubset.update(np.zeros(wrong_shape).tolist() if as_list else np.zeros(wrong_shape))
        assert type(error.value) is DekerIndexError
        assert str(error.value) == f"Invalid data shape: {wrong_shape}; {vsubset.shape} expected"
        assert np.array_equal(stepped_varray[:].read(), before, equal_nan=True)


class DatasetAccessLog:
    """Record which HDF5 datasets are read through h5py while a test runs.

    The h5py hook must be a plain function (a bound method set on a class is not re-bound to the dataset),
    so the hook reports to the log that is active for the current test.
    """

    active: "DatasetAccessLog | None" = None

    def __init__(self) -> None:
        self.reads: list[str] = []

    @property
    def data_reads(self) -> int:
        """Number of reads of the ``data`` datasets of the Arrays."""
        return self.reads.count("/data")


_dataset_read = h5py.Dataset.__getitem__


def _record_read(dataset: h5py.Dataset, args: Any, new_dtype: Any = None) -> Any:
    """Record a read of the dataset in the active log and perform it.

    :param dataset: dataset being read
    :param args: index expression
    :param new_dtype: dtype to read as
    :returns: the read data
    """
    if DatasetAccessLog.active is not None:
        DatasetAccessLog.active.reads.append(dataset.name)
    return _dataset_read(dataset, args, new_dtype)


@pytest.fixture
def access(mocker: MockerFixture) -> Iterator[DatasetAccessLog]:
    mocker.patch.object(h5py.Dataset, "__getitem__", _record_read)
    log = DatasetAccessLog()
    DatasetAccessLog.active = log
    try:
        yield log
    finally:
        DatasetAccessLog.active = None


@pytest.fixture
def split_varray(client: Client) -> Iterator[VArray]:
    """A VArray of shape (15, 10) split into three Arrays (5, 10) along the first axis, with data in every cell."""
    schema = VArraySchema(
        dtype=float,
        dimensions=[DimensionSchema(name="x", size=15), DimensionSchema(name="y", size=10)],
        vgrid=(3, 1),
    )
    collection = client.create_collection("split_varray_reads", schema)
    try:
        varray = collection.create()
        varray[:].update(np.arange(1, 151, dtype=float).reshape(15, 10))
        yield varray
    finally:
        collection.delete()


# Subsets of the (15, 10) VArray and the number of Arrays they cover only partially
ARRAY_COVERAGE_CASES = [
    pytest.param(np.index_exp[:], 0, id="whole-varray"),
    pytest.param(np.index_exp[0:5], 0, id="first-Array-whole"),
    pytest.param(np.index_exp[5:15], 0, id="last-two-Arrays-whole"),
    pytest.param(np.index_exp[2:15], 1, id="first-Array-partial-rest-whole"),
    pytest.param(np.index_exp[0:7], 1, id="first-Array-whole-second-partial"),
    pytest.param(np.index_exp[2:7], 2, id="two-Arrays-partial"),
    pytest.param(np.index_exp[:, 0:5], 3, id="every-Array-partial"),
    pytest.param(np.index_exp[3], 1, id="one-row-of-the-first-Array"),
    pytest.param(np.index_exp[4:11], 2, id="outer-Arrays-partial-middle-whole"),
]


class TestVSubsetArrayReads:
    """A write or a clear reads an Array only when it covers the Array partially; a fully covered Array is replaced."""

    @pytest.mark.parametrize(("index_exp", "partial_arrays"), ARRAY_COVERAGE_CASES)
    def test_update_reads_only_partially_covered_arrays(
        self, split_varray: VArray, access: DatasetAccessLog, index_exp: Slice, partial_arrays: int
    ):
        before = split_varray[:].read()
        data = np.full(before[index_exp].shape, -1.0)
        reads_before = access.data_reads  # the Arrays read by the line above

        split_varray[index_exp].update(data)
        reads = access.data_reads - reads_before

        expected = before.copy()
        expected[index_exp] = data
        assert np.array_equal(split_varray[:].read(), expected)
        assert reads == partial_arrays

    @pytest.mark.parametrize(("index_exp", "partial_arrays"), ARRAY_COVERAGE_CASES)
    def test_clear_reads_only_partially_covered_arrays(
        self, split_varray: VArray, access: DatasetAccessLog, index_exp: Slice, partial_arrays: int
    ):
        before = split_varray[:].read()
        reads_before = access.data_reads  # the Arrays read by the line above

        split_varray[index_exp].clear()
        reads = access.data_reads - reads_before

        expected = before.copy()
        expected[index_exp] = np.nan
        assert np.array_equal(split_varray[:].read(), expected, equal_nan=True)
        assert reads == partial_arrays


if __name__ == "__main__":
    pytest.main()


class CancelOnFirstCall:
    """Stand for a method of an adapter: the first call cancels the scope, every call does the real work.

    :param scope: token of the cancellation scope
    :param method: the real method
    """

    def __init__(self, scope: SimpleToken, method):
        self.scope = scope
        self.method = method
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        if self.calls == 1:
            self.scope.cancel()
        return self.method(*args, **kwargs)


@pytest.fixture
def lookalike_varray(client: Client, name: str, request: pytest.FixtureRequest) -> Iterator[VArray]:
    """A VArray of one axis of ``CLEARING_CELLS`` cells of the dtype of the parameter, of two Arrays, so a region of two
    cells lies in both, each cell holding ``WRITTEN_BEFORE``, with the fill value ``CLEARING_FILL``; its collection is
    deleted after the test."""
    collection = client.create_collection(
        name,
        VArraySchema(
            dtype=request.param,
            dimensions=[DimensionSchema(name="x", size=CLEARING_CELLS)],
            vgrid=(2,),
            fill_value=CLEARING_FILL,
        ),
    )
    try:
        varray = collection.create()
        varray[:].update(np.full(CLEARING_CELLS, WRITTEN_BEFORE, dtype=request.param))
        yield varray
    finally:
        collection.delete()


class TestVArrayValuesWhoseBytesAreTheClearingBody:
    """The values whose bytes are ``[]`` are data for a VArray too: the contract deker-server and its client rely on.

    See ``CLEARING_LOOKALIKE_WRITES`` of the tests of the Array subsets for the values and why they matter.
    """

    @pytest.mark.parametrize(
        ("lookalike_varray", "values", "index"), CLEARING_LOOKALIKE_WRITES, indirect=["lookalike_varray"]
    )
    def test_written_and_read_back(self, lookalike_varray: VArray, values: list[int] | int, index: Slice):
        """The values are written into the region and read back as they are; the other cells keep their data.

        Why the case exists: these values in this dtype are the two bytes 0x5B 0x5D, the body of a clearing of
        deker-server. The server writes them as data when they come as ``application/octet-stream``, as
        deker-server-adapters sends a write; the local write of a VArray keeps them the same way, also when the
        region lies in two Arrays.
        """
        # the parameters are checked themselves: these values in this dtype are the two bytes of ``[]``
        assert np.array(values, dtype=lookalike_varray.dtype).tobytes() == b"[]"
        expected = np.full(CLEARING_CELLS, WRITTEN_BEFORE, dtype=lookalike_varray.dtype)
        expected[index] = values

        lookalike_varray[index].update(values)

        assert np.array_equal(lookalike_varray[index].read(), values)
        assert np.array_equal(lookalike_varray[:].read(), expected)

    @pytest.mark.parametrize(
        ("lookalike_varray", "values", "index"), CLEARING_LOOKALIKE_WRITES, indirect=["lookalike_varray"]
    )
    def test_cleared_to_the_fill_value(self, lookalike_varray: VArray, values: list[int] | int, index: Slice):
        """A clearing of the same region gives its cells the fill value, after the values were written there.

        The counterpart of the write: deker-server clears the region for the JSON ``[]`` of deker-server-adapters,
        and the cells get the fill value of the schema, as a local clearing gives them.
        """
        expected = np.full(CLEARING_CELLS, WRITTEN_BEFORE, dtype=lookalike_varray.dtype)
        expected[index] = CLEARING_FILL
        lookalike_varray[index].update(values)

        lookalike_varray[index].clear()

        assert np.array_equal(lookalike_varray[:].read(), expected)


def read_slowly(*args, **kwargs):
    """Stand for a read of the storage that takes two seconds."""
    time.sleep(2)
    return np.zeros((5, 5, 5))


class TestVSubsetTimeoutAndCancellation:
    """A VSubset reads and writes its Arrays under one token of the operation."""

    @pytest.fixture
    def one_worker(self, inserted_varray: VArray, mocker) -> Iterator[None]:
        """Run the Arrays of the VArray one after another, so the order of the cancellation is known."""
        executor = ThreadPoolExecutor(1)
        mocker.patch.object(inserted_varray._adapter, "executor", executor)
        yield
        executor.shutdown()

    @pytest.mark.parametrize("operation", ["read", "update", "clear"])
    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [pytest.param({"timeout": 5}, 5, id="given"), pytest.param({}, Sentinel, id="not-given")],
    )
    def test_timeout_reaches_the_adapter_of_every_array(
        self, inserted_varray: VArray, mocker, operation, kwargs, expected
    ):
        adapter = inserted_varray._VArray__array_adapter
        method = {"read": "read_data", "update": "update", "clear": "clear"}[operation]
        adapter_call = mocker.patch.object(adapter, method, return_value=np.zeros((3, 3, 3)))
        args = (1.0,) if operation == "update" else ()
        getattr(inserted_varray[0:3, 0:3, 0:3], operation)(*args, **kwargs)
        assert adapter_call.call_count == 1
        assert adapter_call.call_args.kwargs["timeout"] == expected
        assert isinstance(adapter_call.call_args.kwargs["token"], AbstractToken)

    @pytest.mark.parametrize("operation", ["read", "update", "clear"])
    @pytest.mark.parametrize("timeout", [0, -1, 1.5, True, "10", None])
    def test_invalid_timeout_is_rejected(self, inserted_varray: VArray, operation, timeout):
        args = (1.0,) if operation == "update" else ()
        with pytest.raises(DekerValidationError):
            getattr(inserted_varray[:], operation)(*args, timeout=timeout)

    @pytest.mark.parametrize("operation", ["read", "update", "clear"])
    def test_cancelled_scope_stops_before_any_array(
        self, inserted_varray: VArray, array_data: np.ndarray, mocker, operation
    ):
        adapter = inserted_varray._VArray__array_adapter
        spies = [mocker.spy(adapter, method) for method in ("read_data", "update", "clear", "delete", "create")]
        token = SimpleToken()
        token.cancel()
        args = (1.0,) if operation == "update" else ()
        with cancellation_scope(token), pytest.raises(DekerCancelledError):
            getattr(inserted_varray[:], operation)(*args)
        assert all(spy.call_count == 0 for spy in spies)
        np.testing.assert_array_equal(inserted_varray[:].read(), array_data)

    @pytest.mark.timeout(20)
    def test_read_cancelled_after_the_first_array_reads_no_other(self, inserted_varray: VArray, one_worker, mocker):
        adapter = inserted_varray._VArray__array_adapter
        scope = SimpleToken()
        first_read = CancelOnFirstCall(scope, adapter.read_data)
        mocker.patch.object(adapter, "read_data", side_effect=first_read)
        with cancellation_scope(scope), pytest.raises(DekerCancelledError):
            inserted_varray[:].read()
        assert first_read.calls == 1

    @pytest.mark.timeout(20)
    def test_read_over_its_timeout_returns_no_data(self, inserted_varray: VArray, mocker):
        adapter = inserted_varray._VArray__array_adapter
        mocker.patch.object(adapter.storage_adapter, "read_data", side_effect=read_slowly)
        start = time.monotonic()
        with pytest.raises(DekerTimeoutError):
            inserted_varray[:].read(timeout=1)
        assert time.monotonic() - start < 10

    @pytest.mark.timeout(20)
    def test_write_cancelled_after_the_first_file_is_started_goes_to_its_end(
        self, inserted_varray: VArray, one_worker, mocker
    ):
        adapter = inserted_varray._VArray__array_adapter
        scope = SimpleToken()
        first_write = CancelOnFirstCall(scope, adapter.storage_adapter.update_data)
        mocker.patch.object(adapter.storage_adapter, "update_data", side_effect=first_write)
        with cancellation_scope(scope):
            inserted_varray[:].update(7.0)
        assert first_write.calls == 8
        np.testing.assert_array_equal(inserted_varray[:].read(), np.full((10, 10, 10), 7.0))

    @pytest.mark.timeout(20)
    def test_write_cancelled_before_any_file_changes_nothing(
        self, inserted_varray: VArray, array_data: np.ndarray, mocker
    ):
        adapter = inserted_varray._VArray__array_adapter
        update_data = mocker.spy(adapter.storage_adapter, "update_data")
        token = SimpleToken()
        token.cancel()
        with cancellation_scope(token), pytest.raises(DekerCancelledError):
            inserted_varray[:].update(7.0)
        update_data.assert_not_called()
        np.testing.assert_array_equal(inserted_varray[:].read(), array_data)

    @pytest.mark.timeout(20)
    def test_write_cancelled_after_its_start_before_any_file_changes_nothing(
        self, inserted_varray: VArray, array_data: np.ndarray, mocker
    ):
        """The scope is cancelled after the entry check of the write: every Array stops at its own check."""
        adapter = inserted_varray._VArray__array_adapter
        scope = SimpleToken()
        process_data = CancelOnFirstCall(scope, adapter._process_data)
        mocker.patch.object(adapter, "_process_data", side_effect=process_data)
        update_data = mocker.spy(adapter.storage_adapter, "update_data")
        with cancellation_scope(scope), pytest.raises(DekerCancelledError) as error:
            inserted_varray[:].update(7.0)
        assert type(error.value) is DekerCancelledError
        assert process_data.calls == 1
        update_data.assert_not_called()
        np.testing.assert_array_equal(inserted_varray[:].read(), array_data)

    @pytest.mark.timeout(20)
    @pytest.mark.parametrize("setting", [False, True], ids=["argument", "client-setting"])
    def test_write_waits_for_a_held_array_up_to_its_timeout(self, inserted_varray: VArray, mocker, setting):
        adapter = inserted_varray._VArray__array_adapter
        kwargs = {"timeout": 1}
        if setting:
            mocker.patch.object(adapter.ctx.config, "write_lock_timeout", 1)
            kwargs = {}
        held = inserted_varray[0:5, 0:5, 0:5]._VSubset__arrays[0]
        array = inserted_varray[:]._create_array_from_vposition(held.vposition)
        holder = Flock(adapter._get_main_path_to_file(array), shared=True)
        holder.acquire()
        try:
            start = time.monotonic()
            with pytest.raises(DekerLockError, match="written partly: 1 of 8"):
                inserted_varray[:].update(7.0, **kwargs)
            assert time.monotonic() - start < 2.5
        finally:
            holder.release()


def varray_main_file(varray: VArray) -> Path:
    """Json file of a VArray.

    :param varray: the VArray
    :returns: path to its json file
    """
    adapter = varray._adapter
    return get_main_path(varray.id, adapter.collection_path / adapter.data_dir) / (varray.id + adapter.file_ext)


# the text of a deleted collection as the server adapters give it
COLLECTION_GONE_ON_THE_SERVER = "Couldn't fetch array: Collection test not found"
# the text of a deleted VArray, as ``not_deleted`` gives it for the update
NOT_EXISTING_VSUBSET = "{subset} doesn't exist, create new or get an instance again to be able to call VSubset.update"


class MoveAwayOnFirstWrite:
    """Stand for ``update`` of the Arrays adapter: the first call moves away the file of the Array being written, and
    the json file of the VArray if it is given, as a deletion meanwhile does; every call does the real work then.

    The Array is found already: its file leaves between the lookup and the lock.

    :param method: the real method
    :param target: where the files are moved to
    :param varray_file: json file of the VArray, moved too when the VArray is deleted
    """

    def __init__(self, method, target: Path, varray_file: Path | None = None) -> None:
        self.method = method
        self.target = target
        self.varray_file = varray_file
        self.gone: list[Path] = []

    def __call__(self, array, *args, **kwargs):
        if not self.gone:
            file = array_main_file(array)
            for path in (self.varray_file, file):
                if path is not None:
                    path.rename(self.target / path.name)
            self.gone.append(file)
        return self.method(array, *args, **kwargs)


class MoveTheCollectionAwayOnFirstWrite:
    """Stand for ``update`` of the Arrays adapter: the first call moves the directory of the collection away, as its
    deletion meanwhile does; every call does the real work then.

    :param method: the real method
    :param collection: the directory of the collection
    :param target: where the directory is moved to
    """

    def __init__(self, method, collection: Path, target: Path) -> None:
        self.method = method
        self.collection = collection
        self.target = target
        self.calls = 0

    def __call__(self, array, *args, **kwargs):
        self.calls += 1
        if self.calls == 1:
            self.collection.rename(self.target)
        return self.method(array, *args, **kwargs)


class TestVSubsetOfAVArrayWhoseFileIsGone:
    """A VArray whose json file is gone does not exist; an Array gone from a living VArray is a partial write."""

    @pytest.fixture
    def one_worker(self, inserted_varray: VArray, mocker) -> Iterator[None]:
        """Run the Arrays of the VArray one after another, so the first written Array is known."""
        executor = ThreadPoolExecutor(1)
        mocker.patch.object(inserted_varray._adapter, "executor", executor)
        yield
        executor.shutdown()

    @pytest.mark.parametrize("operation", ["read", "update", "clear"])
    def test_file_gone_before_the_call(self, inserted_varray: VArray, tmp_path: Path, operation: str):
        """The directory of the json file stays: the subset still tells that the VArray does not exist."""
        file = varray_main_file(inserted_varray)
        file.rename(tmp_path / file.name)
        subset = inserted_varray[:]
        args = (1.0,) if operation == "update" else ()
        with pytest.raises(DekerInstanceNotExistsError) as error:
            getattr(subset, operation)(*args)
        assert str(error.value) == (
            f"{subset} doesn't exist, create new or get an instance again to be able to call VSubset.{operation}"
        )
        assert file.parent.is_dir()

    @pytest.mark.parametrize("operation", ["read", "update", "clear"])
    def test_collection_deleted_before_the_call(self, inserted_varray: VArray, operation: str):
        """The collection of the VArray is deleted: the subset tells that the collection does not exist."""
        subset = inserted_varray[:]
        inserted_varray._collection.delete()
        args = (1.0,) if operation == "update" else ()
        with pytest.raises(DekerCollectionNotExistsError) as error:
            getattr(subset, operation)(*args)
        assert type(error.value) is DekerCollectionNotExistsError
        assert str(error.value) == f"Collection {inserted_varray.collection} does not exist at this storage"

    @pytest.mark.timeout(60)
    def test_collection_deleted_during_the_write(self, inserted_varray: VArray, one_worker, tmp_path: Path, mocker):
        """The Arrays meet the collection gone: the write tells that the collection does not exist."""
        adapter = inserted_varray._VArray__array_adapter
        collection = adapter.collection_path
        deletion = MoveTheCollectionAwayOnFirstWrite(adapter.update, collection, tmp_path / "away")
        mocker.patch.object(adapter, "update", side_effect=deletion)
        subset = inserted_varray[:]
        try:
            with pytest.raises(DekerCollectionNotExistsError) as error:
                subset.update(7.0)
            assert str(error.value) == f"Collection {inserted_varray.collection} does not exist at this storage"
            assert deletion.calls == 1  # the next Arrays are not found any more, their creation is refused
        finally:
            (tmp_path / "away").rename(collection)  # put back for the deletion of the fixture

    @pytest.mark.timeout(60)
    def test_varray_deleted_during_the_write(self, inserted_varray: VArray, one_worker, tmp_path: Path, mocker):
        adapter = inserted_varray._VArray__array_adapter
        deletion = MoveAwayOnFirstWrite(adapter.update, tmp_path, varray_main_file(inserted_varray))
        mocker.patch.object(adapter, "update", side_effect=deletion)
        subset = inserted_varray[:]
        try:
            with pytest.raises(DekerInstanceNotExistsError) as error:
                subset.update(7.0)
            assert str(error.value) == NOT_EXISTING_VSUBSET.format(subset=subset)
            assert len(deletion.gone) == 1
        finally:
            # the deleted VArray and its gone Array are put back for the deletion of the fixture
            for path in [varray_main_file(inserted_varray), *deletion.gone] if deletion.gone else []:
                (tmp_path / path.name).rename(path)

    @pytest.mark.timeout(60)
    def test_array_gone_from_a_living_varray_is_a_partial_write(
        self, inserted_varray: VArray, one_worker, tmp_path: Path, mocker
    ):
        """The other Arrays are written; the gone one is reported as not existing, not as a raw FileNotFoundError."""
        adapter = inserted_varray._VArray__array_adapter
        subset = inserted_varray[:]
        arrays = [subset._create_array_from_vposition(position.vposition) for position in subset._VSubset__arrays]
        before = {array_main_file(array): array[:].read() for array in arrays}
        move = MoveAwayOnFirstWrite(adapter.update, tmp_path)
        mocker.patch.object(adapter, "update", side_effect=move)
        try:
            with pytest.raises(DekerVSubsetError) as error:
                subset.update(7.0)
            assert error.value.message == (
                f"{subset!s} is written partly: 1 of {len(arrays)} Arrays failed, the others are written"
            )
            assert len(move.gone) == 1
            assert len(error.value.exceptions) == 1
            assert error.value.exceptions[0].startswith(
                repr(DekerInstanceNotExistsError(f"{move.gone[0]} doesn't exist"))
            )
        finally:
            for file in move.gone:
                (tmp_path / file.name).rename(file)
        for array in arrays:
            file = array_main_file(array)
            expected = before[file] if file in move.gone else np.full(inserted_varray.arrays_shape, 7.0)
            np.testing.assert_array_equal(array[:].read(), expected)

    def test_array_gone_before_its_lookup_is_a_broken_symlink(self, inserted_varray: VArray, tmp_path: Path):
        """The file of an Array is gone and its symlink is left: the lookup of the Array finds a broken symlink.

        The search by the primary attributes during a deletion is not decided yet: it stays as it is (a guard).
        """
        subset = inserted_varray[:]
        positions = [position.vposition for position in subset._VSubset__arrays]
        file = array_main_file(subset._create_array_from_vposition(positions[0]))
        file.rename(tmp_path / file.name)
        try:
            with pytest.raises(DekerVSubsetError) as error:
                subset.update(7.0)
            assert error.value.message == (
                f"{subset!s} is written partly: 1 of {len(positions)} Arrays failed, the others are written"
            )
            assert len(error.value.exceptions) == 1
            assert error.value.exceptions[0].startswith("DekerBrokenSymlinkError(")
        finally:
            (tmp_path / file.name).rename(file)

    @pytest.mark.parametrize(
        "others",
        [
            pytest.param(None, id="alone"),
            pytest.param(DekerLockError("held by a writer"), id="with-a-lock-error"),
            pytest.param(OSError("disk full"), id="with-another-failure"),
        ],
    )
    def test_missing_array_of_a_deleted_varray_raises_not_exists(self, inserted_varray: VArray, mocker, others):
        """The VArray is checked once more only on the way of the error, and found deleted."""
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failures = [DekerInstanceNotExistsError("gone"), others] + [None] * (arrays - 2)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failures)
        is_deleted = mocker.patch.object(VSubset, "_is_deleted", side_effect=[False, True])
        with pytest.raises(DekerInstanceNotExistsError) as error:
            subset.update(np.zeros(subset.shape))
        assert str(error.value) == NOT_EXISTING_VSUBSET.format(subset=subset)
        assert is_deleted.call_count == 2

    @pytest.mark.parametrize("collection_deleted", [True, False], ids=["collection-deleted", "collection-in-place"])
    def test_missing_array_of_a_deleted_varray_asks_its_collection(
        self, inserted_varray: VArray, mocker, collection_deleted: bool
    ):
        """The VArray is found deleted on the way of the error: its collection decides which error it is."""
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failures = [DekerInstanceNotExistsError("gone")] + [None] * (arrays - 1)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failures)
        mocker.patch.object(VSubset, "_is_deleted", side_effect=[False, True])
        asked = mocker.patch.object(Collection, "_is_deleted", return_value=collection_deleted)
        expected = DekerCollectionNotExistsError if collection_deleted else DekerInstanceNotExistsError
        with pytest.raises(expected) as error:
            subset.update(np.zeros(subset.shape))
        assert type(error.value) is expected
        if collection_deleted:
            assert str(error.value) == f"Collection {inserted_varray.collection} does not exist at this storage"
        else:
            assert str(error.value) == NOT_EXISTING_VSUBSET.format(subset=subset)
        assert asked.call_count == 1

    @pytest.mark.parametrize(
        "others",
        [
            pytest.param(None, id="alone"),
            pytest.param(DekerInstanceNotExistsError("gone"), id="with-a-missing-array"),
            pytest.param(DekerLockError("held by a writer"), id="with-a-lock-error"),
            pytest.param(OSError("disk full"), id="with-another-failure"),
        ],
    )
    @pytest.mark.parametrize("varray_deleted", [False, True], ids=["varray-found-living", "varray-found-deleted"])
    def test_missing_collection_raises_the_collection_error_itself(
        self, inserted_varray: VArray, mocker, others: Exception | None, varray_deleted: bool
    ):
        """An Array tells that the collection does not exist: that error itself, nothing else is asked.

        So the server adapters, whose VArray is never found deleted, give it as the local ones do.
        """
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failure = DekerCollectionNotExistsError(COLLECTION_GONE_ON_THE_SERVER)
        mocker.patch.object(
            VSubset, "_VSubset__update_array_data", side_effect=[failure, others] + [None] * (arrays - 2)
        )
        is_deleted = mocker.patch.object(VSubset, "_is_deleted", side_effect=[False, varray_deleted])
        asked = mocker.spy(Collection, "_is_deleted")
        with pytest.raises(DekerCollectionNotExistsError) as error:
            subset.update(np.zeros(subset.shape))
        assert error.value is failure
        assert str(error.value) == COLLECTION_GONE_ON_THE_SERVER
        assert is_deleted.call_count == 1  # the entry check only
        assert asked.call_count == 0

    @pytest.mark.parametrize(
        ("first", "expected"),
        [
            pytest.param(DekerCriticalError("no collections directory"), DekerCriticalError, id="critical"),
            pytest.param(TokenCancelledError("cancelled", SimpleToken()), DekerCancelledError, id="cancelled"),
        ],
    )
    def test_critical_and_cancellation_win_over_a_missing_collection(
        self, inserted_varray: VArray, mocker, first: Exception, expected: type[Exception]
    ):
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failures = [first, DekerCollectionNotExistsError(COLLECTION_GONE_ON_THE_SERVER)] + [None] * (arrays - 2)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failures)
        is_deleted = mocker.patch.object(VSubset, "_is_deleted", return_value=False)
        with pytest.raises(expected) as error:
            subset.update(np.zeros(subset.shape))
        assert type(error.value) is expected
        assert str(error.value) == str(first)
        assert is_deleted.call_count == 1

    def test_missing_array_of_a_living_varray_with_a_lock_error_is_a_partial_write(
        self, inserted_varray: VArray, mocker
    ):
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failures = [DekerInstanceNotExistsError("gone"), DekerLockError("held by a writer")] + [None] * (arrays - 2)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failures)
        is_deleted = mocker.patch.object(VSubset, "_is_deleted", return_value=False)
        with pytest.raises(DekerVSubsetError) as error:
            subset.update(np.zeros(subset.shape))
        assert (
            error.value.message == f"{subset!s} is written partly: 2 of {arrays} Arrays failed, the others are written"
        )
        assert sorted(text.split("(")[0] for text in error.value.exceptions) == [
            "DekerInstanceNotExistsError",
            "DekerLockError",
        ]
        assert is_deleted.call_count == 2

    def test_cancellation_wins_over_a_missing_array(self, inserted_varray: VArray, mocker):
        """A cancelled Array means nothing is started: the write is cancelled, the VArray is not checked again."""
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        failures = [
            TokenCancelledError("cancelled", SimpleToken()),
            DekerInstanceNotExistsError("gone"),
        ] + [None] * (arrays - 2)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failures)
        is_deleted = mocker.patch.object(VSubset, "_is_deleted", side_effect=[False, True])
        with pytest.raises(DekerCancelledError) as error:
            subset.update(np.zeros(subset.shape))
        assert str(error.value) == "cancelled"
        assert is_deleted.call_count == 1

    @pytest.mark.parametrize(
        ("failure", "expected"),
        [
            pytest.param(DekerLockError("held by a writer"), DekerLockError, id="locks-only"),
            pytest.param(OSError("disk full"), DekerVSubsetError, id="other-failures-only"),
        ],
    )
    def test_failures_without_a_missing_array_do_not_check_the_varray(
        self, inserted_varray: VArray, mocker, failure, expected
    ):
        """Without a missing Array the errors stay as they were, and the VArray is not checked again (a guard)."""
        subset = inserted_varray[:]
        arrays = len(subset._VSubset__arrays)
        mocker.patch.object(VSubset, "_VSubset__update_array_data", side_effect=failure)
        is_deleted = mocker.patch.object(VSubset, "_is_deleted", side_effect=[False, True])
        with pytest.raises(expected) as error:
            subset.update(np.zeros(subset.shape))
        assert type(error.value) is expected
        if expected is DekerLockError:
            assert str(error.value) == (
                f"{subset!s} is written partly: {arrays} of {arrays} Arrays were not released in time, "
                f"the others are written; repeat the write: {'; '.join(['held by a writer'] * arrays)}"
            )
        else:
            assert error.value.message == (
                f"{subset!s} is written partly: {arrays} of {arrays} Arrays failed, the others are written"
            )
        assert is_deleted.call_count == 1

    def test_successful_write_checks_the_varray_once(self, inserted_varray: VArray, mocker):
        """No extra look at the disk on the way of success: the VArray is checked by the entry check only."""
        is_deleted = mocker.spy(inserted_varray._adapter, "is_deleted")
        inserted_varray[:].update(7.0)
        assert is_deleted.call_count == 1
        np.testing.assert_array_equal(inserted_varray[:].read(), np.full(inserted_varray.shape, 7.0))


# --- a write that creates an Array meets the deletion of its VArray: the real creator of the local adapters ---------

BEFORE_FIRST_DIRECTORY = "before the first directory"
BETWEEN_DIRECTORY_LEVELS = "between the levels of the directory of the main file"
BEFORE_SYMLINK_DIRECTORIES = "between the directory of the main file and the directory of the symlink"
BEFORE_MAIN_FILE = "after the directories, before the main file"
WHILE_MAIN_FILE_IS_WRITTEN = "while the main file is written"
BEFORE_SYMLINK = "before the symlink"
BEFORE_CHECK = "before the check"
AFTER_CHECK = "after the check"


class AtPoint:
    """Hook of a creator: runs an action once, when the creator reaches the point.

    :param point: point of the creator the action runs at
    :param action: function to call
    :param arguments: arguments of the function
    """

    def __init__(self, point: str, action, *arguments) -> None:
        self.point = point
        self.action = action
        self.arguments = arguments
        self.done = False

    def __call__(self, point: str) -> None:
        if point == self.point and not self.done:
            self.done = True
            self.action(*self.arguments)


class AroundCall:
    """Stand for a function a creator calls on its way: tells the hook the points before and after the calls.

    :param original: the real function
    :param hook: hook of the creator
    :param before: points told before the calls, by the number of the call from 0
    :param after: points told after the calls, by the number of the call from 0, whatever the call ended with
    """

    def __init__(
        self, original, hook, before: dict[int, str] | None = None, after: dict[int, str] | None = None
    ) -> None:
        self.original = original
        self.hook = hook
        self.before = before or {}
        self.after = after or {}
        self.calls = 0

    def __call__(self, *args, **kwargs):
        number = self.calls
        self.calls += 1
        if number in self.before:
            self.hook(self.before[number])
        try:
            return self.original(*args, **kwargs)
        finally:
            if number in self.after:
                self.hook(self.after[number])


def watch_array_creator(mocker: MockerFixture, adapter, hook) -> None:
    """Tell the hook every point the creator of the local Arrays adapter reaches, by the calls it makes on its way.

    :param mocker: mocker of the test: the calls are restored after it
    :param adapter: the local Arrays adapter
    :param hook: hook of the creator
    """
    directories = AroundCall(Paths.create, hook, before={0: BEFORE_FIRST_DIRECTORY})
    mocker.patch.object(Paths, "create", autospec=True, side_effect=directories)
    # the levels of the directory of the main file are made first, one ``os.mkdir`` each: the data directory and
    # the directories of the id; then those of the symlink
    levels = len(get_main_path(str(uuid.uuid4()), Path(adapter.data_dir)).parts)
    mkdir = AroundCall(os.mkdir, hook, before={levels: BEFORE_SYMLINK_DIRECTORIES}, after={0: BETWEEN_DIRECTORY_LEVELS})
    mocker.patch.object(os, "mkdir", side_effect=mkdir)
    main = AroundCall(adapter._create_main_file, hook, before={0: BEFORE_MAIN_FILE})
    mocker.patch.object(adapter, "_create_main_file", side_effect=main)
    storage = adapter.storage_adapter
    written = AroundCall(storage._create_meta_dataset, hook, before={0: WHILE_MAIN_FILE_IS_WRITTEN})
    mocker.patch.object(storage, "_create_meta_dataset", side_effect=written)
    symlink = AroundCall(os.symlink, hook, before={0: BEFORE_SYMLINK}, after={0: BEFORE_CHECK})
    mocker.patch.object(os, "symlink", side_effect=symlink)
    created = AroundCall(adapter._create_on_disk, hook, after={0: AFTER_CHECK})
    mocker.patch.object(adapter, "_create_on_disk", side_effect=created)


class MovedAway:
    """Stand for the trash of the deletion design: what is deleted leaves the collection in one rename.

    :param directory: directory to move into, made here
    """

    def __init__(self, directory: Path) -> None:
        directory.mkdir()
        self.directory = directory

    def move(self, path: Path) -> None:
        """Move a file or a directory here under a new name; a missing one is not an error.

        :param path: what to move
        """
        try:
            os.rename(path, self.directory / uuid.uuid4().hex)
        except FileNotFoundError:
            pass


def collection_files(collection: Collection) -> list[str]:
    """List the files and the symlinks of a collection, relative to it; the directories are not listed.

    :param collection: the collection
    :returns: sorted relative paths
    """
    root = collection.path
    return sorted(os.path.relpath(os.path.join(path, name), root) for path, _, names in os.walk(root) for name in names)


class TestVSubsetWriteMeetsTheDeletionOfItsVArray:
    """A write that creates an Array of a VArray deleted meanwhile tells that the VArray does not exist (B8)."""

    @staticmethod
    def first_array(varray: VArray) -> VSubset:
        """Take the subset of the first Array of a VArray: its write creates one Array.

        :param varray: the VArray
        :returns: the subset
        """
        return varray[tuple(slice(0, size) for size in varray.arrays_shape)]

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize(
        ("point", "moved"),
        [
            (BEFORE_FIRST_DIRECTORY, 2),
            (BETWEEN_DIRECTORY_LEVELS, 2),
            (BEFORE_SYMLINK_DIRECTORIES, 2),
            (BEFORE_MAIN_FILE, 2),
            (WHILE_MAIN_FILE_IS_WRITTEN, 2),
            (BEFORE_SYMLINK, 2),
            (BEFORE_CHECK, 4),
            (AFTER_CHECK, 4),
        ],
    )
    def test_write_tells_that_the_varray_does_not_exist(
        self, varray_collection: Collection, point: str, moved: int, mocker: MockerFixture
    ):
        """The deletion runs at the point of the creator, in its thread: it takes no lock, so nothing waits."""
        varray = varray_collection.create()
        adapter = varray._VArray__array_adapter
        trash = Path(adapter.uri.path) / adapter.ctx.config.trash_directory
        assert list(trash.iterdir()) == []
        hook = AtPoint(point, partial(varray.delete, _empty_trash=False))
        watch_array_creator(mocker, adapter, hook)
        subset = self.first_array(varray)
        with pytest.raises(DekerInstanceNotExistsError) as error:
            subset.update(7.0)
        assert str(error.value) == NOT_EXISTING_VSUBSET.format(subset=subset)
        assert hook.done
        # no file of the VArray or of its Arrays is left in the collection
        assert collection_files(varray_collection) == [f"{varray_collection.name}.json"]
        # the files of the VArray, and of its Array once the Array has its symlink, nothing else
        assert len(list(trash.iterdir())) == moved
        adapter.empty_trash(background=False)
        assert list(trash.iterdir()) == []

    @pytest.mark.timeout(60)
    def test_array_gone_from_a_living_varray_while_it_is_created_is_a_partial_write(
        self, varray_collection: Collection, tmp_path: Path, mocker: MockerFixture
    ):
        """The symlinks of the Arrays of a living VArray leave before the creator makes its symlink."""
        varray = varray_collection.create()
        adapter = varray._VArray__array_adapter
        trash = MovedAway(tmp_path / "trash")
        symlinks = adapter.collection_path / adapter.symlinks_dir / varray.id
        hook = AtPoint(BEFORE_SYMLINK, trash.move, symlinks)
        watch_array_creator(mocker, adapter, hook)
        subset = self.first_array(varray)
        array_symlink = symlinks / "-".join(["0"] * len(varray.vgrid))
        try:
            with pytest.raises(DekerVSubsetError) as error:
                subset.update(7.0)
            assert error.value.message == f"{subset!s} is written partly: 1 of 1 Arrays failed, the others are written"
            assert len(error.value.exceptions) == 1
            assert error.value.exceptions[0].startswith(
                repr(DekerInstanceNotExistsError(f"{array_symlink} doesn't exist"))
            )
            assert hook.done
            assert [path for path in collection_files(varray_collection) if path.startswith(adapter.data_dir)] == []
        finally:
            varray.delete()


def trash_of_varray(varray: VArray) -> Path:
    """Find the trash of the storage of a VArray.

    :param varray: the VArray
    :returns: the trash
    """
    return Path(varray._adapter.uri.path) / varray._adapter.ctx.config.trash_directory


class TestVSubsetClearFlagsAndLocks:
    """``VSubset.clear``: the Arrays covered entirely go to the trash, the partly covered ones are cleared in place,
    the trash is emptied once at the end by the flags of the call."""

    @pytest.mark.parametrize(
        ("kwargs", "calls"),
        [
            pytest.param({}, [{"background": False}], id="default"),
            pytest.param({"background": True}, [{"background": True}], id="background"),
            pytest.param({"_empty_trash": False}, [], id="no-emptying"),
            pytest.param({"background": True, "_empty_trash": False}, [], id="both"),
        ],
    )
    def test_trash_is_emptied_once_by_the_flags(
        self, inserted_varray: VArray, mocker: MockerFixture, client: Client, kwargs: dict, calls: list
    ):
        adapter = inserted_varray._VArray__array_adapter
        empty = mocker.patch.object(adapter, "empty_trash")
        x, y, z = inserted_varray.arrays_shape
        assert inserted_varray[0:x, 0:y, 0 : z + 1].clear(**kwargs) is None
        assert [call.kwargs for call in empty.call_args_list] == calls
        mocker.stopall()
        assert len(list(trash_of_varray(inserted_varray).iterdir())) == 2  # the covered Array: file and symlink
        client.empty_trash()

    @pytest.mark.timeout(60)
    def test_held_array_stops_the_clearing_of_its_part_only(
        self, inserted_varray: VArray, array_data: np.ndarray, mocker: MockerFixture, client: Client
    ):
        """The last Array by position is covered partly and held by a reader: the others are done, the trash is left
        for the next emptying; the clearing again finishes the work once the reader leaves."""
        adapter = inserted_varray._VArray__array_adapter
        x, y, z = inserted_varray.arrays_shape
        subset: VSubset = inserted_varray[:, :, 0 : 2 * z - 1]
        held = subset._create_array_from_vposition((1, 1, 1))
        empty = mocker.spy(adapter, "empty_trash")
        with Flock(adapter._get_main_path_to_file(held), shared=True):
            with pytest.raises(DekerLockError) as error:
                subset.clear(timeout=1)
        assert str(error.value) == f"{held} is locked by its readers or a writer"
        empty.assert_not_called()
        for position in [(0, 0, 0), (0, 1, 0), (1, 0, 0), (1, 1, 0)]:
            assert subset._create_array_from_vposition(position) is None
        read = inserted_varray[:].read()
        assert np.isnan(read[:, :, :z]).all()
        assert np.isnan(read[:x, :, z : 2 * z - 1]).all()
        assert np.isnan(read[x:, :y, z : 2 * z - 1]).all()
        assert np.array_equal(read[x:, y:, z:], array_data[x:, y:, z:])
        assert np.array_equal(read[:x, :, 2 * z - 1], array_data[:x, :, 2 * z - 1])
        assert np.array_equal(read[x:, :y, 2 * z - 1], array_data[x:, :y, 2 * z - 1])
        assert list(trash_of_varray(inserted_varray).iterdir()) != []
        assert subset.clear() is None
        read = inserted_varray[:].read()
        assert np.isnan(read[:, :, : 2 * z - 1]).all()
        assert np.array_equal(read[:, :, 2 * z - 1], array_data[:, :, 2 * z - 1])
        assert list(trash_of_varray(inserted_varray).iterdir()) == []

    @pytest.mark.timeout(60)
    def test_array_covered_by_its_cells_is_cleared_by_replacement(self, client: Client, mocker: MockerFixture):
        """An integer index on an axis of size 1 covers every cell of the Array, though not its shape: the VSubset
        clears it as partly covered, and the adapter clears it by the replacement of its file, not waiting for its
        readers; the trash is emptied once."""
        dimensions = [DimensionSchema(name="x", size=2), DimensionSchema(name="y", size=4)]
        collection = client.create_collection(
            "cells_" + str(os.getpid()), VArraySchema(dimensions=dimensions, dtype=float, vgrid=[2, 1])
        )
        try:
            varray = collection.create()
            varray[:].update(np.arange(8, dtype=float).reshape(2, 4))
            subset: VSubset = varray[0]
            array = subset._create_array_from_vposition((0, 0))
            adapter = varray._VArray__array_adapter
            main = adapter._get_main_path_to_file(array)
            before = os.stat(main).st_ino
            empty = mocker.spy(adapter, "empty_trash")
            delete = mocker.spy(array.__class__, "_delete")
            with Flock(main, shared=True):
                assert subset.clear(timeout=1) is None
            assert os.stat(main).st_ino != before
            delete.assert_not_called()
            empty.assert_called_once_with(background=False)
            read = varray[:].read()
            assert np.isnan(read[0]).all()
            assert np.array_equal(read[1], np.arange(4, 8, dtype=float))
            assert list(trash_of_varray(varray).iterdir()) == []
        finally:
            collection.delete()


RACE_CELLS = 8
WINNER_CELLS = np.index_exp[:4]
LOSER_CELLS = np.index_exp[4:]
WINNER_VALUE = 1.0
LOSER_VALUE = 2.0
# what the other writer does with the Array at the position before the creation of this writer is refused
WINNER_WRITES = "the other writer creates the Array and writes its cells"
WINNER_DELETES = "the other writer creates the Array, writes its cells and deletes the Array again"
NOBODY = "nobody created the Array at the position"
BY_POSITION = DekerArrayAlreadyExistsError(
    "Array with primary attributes {'vid': 'v', 'v_position': [0]} already exists in collection race"
)
BY_ID = DekerArrayAlreadyExistsError("Array with id a already exists in collection race")


class CreatedByAnotherWriter:
    """Stand for ``create`` of the Arrays adapter in a race of two writers through a server, where the creation lock
    of a VArray holds nothing: the other writer does its part first, then the creation of this one ends with the
    error.

    :param adapter: the Arrays adapter; its real ``create`` is taken before the patch
    :param collection: collection of the VArray
    :param winner: what the other writer does: ``WINNER_WRITES``, ``WINNER_DELETES`` or ``NOBODY``
    :param error: the error the creation of this writer ends with
    """

    def __init__(self, adapter, collection: Collection, winner: str, error: Exception) -> None:
        self.adapter = adapter
        self.real = adapter.create
        self.collection = collection
        self.winner = winner
        self.error = error
        self.calls = 0

    def __call__(self, array: Array, *, timeout, token: AbstractToken) -> None:
        self.calls += 1
        if self.winner != NOBODY:
            other = Array(
                collection=self.collection,
                adapter=self.adapter,
                primary_attributes=dict(array.primary_attributes),
                custom_attributes=dict(array.custom_attributes),
            )
            self.real(other, timeout=timeout, token=token)
            other[WINNER_CELLS].update(WINNER_VALUE)
            if self.winner == WINNER_DELETES:
                other._delete(background=False, _empty_trash=True, token=token)
        raise self.error


class MissedLooks:
    """Stand for ``get_id_by_primary_attributes`` of the Arrays adapter: the first looks find nothing, as before
    another writer created the Array, the later ones are real.

    :param real: the real function
    :param missed: number of the first looks that find nothing
    """

    def __init__(self, real, missed: int) -> None:
        self.real = real
        self.missed = missed
        self.calls = 0

    def __call__(self, *args, **kwargs) -> str | None:
        self.calls += 1
        if self.calls <= self.missed:
            return None
        return self.real(*args, **kwargs)


@pytest.fixture
def race_varray(client: Client, name: str) -> Iterator[VArray]:
    """A fresh VArray of one Array of ``RACE_CELLS`` cells, nothing written; its collection is deleted after the
    test."""
    collection = client.create_collection(
        name, VArraySchema(dtype=float, dimensions=[DimensionSchema(name="x", size=RACE_CELLS)], vgrid=(1,))
    )
    try:
        yield collection.create()
    finally:
        collection.delete()


class TestVSubsetWriteLosesTheCreationOfItsArray:
    """Two writers of different cells of one missing Array of a VArray both create it; through a server the creation
    lock holds nothing, the creation of the loser is refused, and the loser writes into the Array of the winner."""

    @staticmethod
    def arrays_of(varray: VArray) -> list[Array]:
        """List the Arrays of a VArray in its collection.

        :param varray: the VArray
        :returns: its Arrays
        """
        return [array for array in varray._VArray__collection.arrays if array._vid == varray.id]

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("error", [BY_POSITION, BY_ID])
    def test_loser_writes_into_the_array_of_the_winner(
        self, race_varray: VArray, error: DekerArrayAlreadyExistsError, mocker: MockerFixture
    ):
        """The Array is looked for again after the refusal and the cells of the loser are written into it under its
        write lock; the cells of the winner stay."""
        subset: VSubset = race_varray[LOSER_CELLS]
        adapter = subset._VSubset__array_adapter
        create = CreatedByAnotherWriter(adapter, race_varray._VArray__collection, WINNER_WRITES, error)
        mocker.patch.object(adapter, "create", side_effect=create)
        lookups = mocker.spy(adapter, "get_id_by_primary_attributes")
        writes = mocker.spy(Subset, "_update")

        assert subset.update(LOSER_VALUE) is None

        assert create.calls == 1
        # before the lock, under the lock, after the refusal
        assert lookups.call_count == 3
        assert writes.call_count == 2  # the cells of the winner, then those of the loser, both by the usual way
        expected = np.full(RACE_CELLS, np.nan)
        expected[WINNER_CELLS] = WINNER_VALUE
        expected[LOSER_CELLS] = LOSER_VALUE
        assert np.array_equal(race_varray[:].read(), expected, equal_nan=True)
        assert len(self.arrays_of(race_varray)) == 1

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize(
        ("winner", "error", "lookups"),
        [
            # the Array of the winner is gone before the loser looks again: the refusal goes out, no second try
            (WINNER_DELETES, BY_POSITION, 3),
            # refused by the id, nothing at the position: the refusal is a real error and goes out as it is
            (NOBODY, BY_ID, 3),
            (NOBODY, BY_POSITION, 3),
            # other errors of the creation, the parents of the refusal too, are not a lost race: no second look
            (NOBODY, DekerValidationError("wrong attributes"), 2),
            (NOBODY, DekerArrayError("creation failed"), 2),
            (WINNER_WRITES, DekerArrayError("creation failed"), 2),
        ],
    )
    def test_creation_error_without_an_array_to_write_goes_out(
        self, race_varray: VArray, winner: str, error: Exception, lookups: int, mocker: MockerFixture
    ):
        """The write fails as before the fix: a partial write carrying the error of the creation; the creation is
        tried once."""
        subset: VSubset = race_varray[LOSER_CELLS]
        adapter = subset._VSubset__array_adapter
        create = CreatedByAnotherWriter(adapter, race_varray._VArray__collection, winner, error)
        mocker.patch.object(adapter, "create", side_effect=create)
        lookup = mocker.spy(adapter, "get_id_by_primary_attributes")

        with pytest.raises(DekerVSubsetError) as raised:
            subset.update(LOSER_VALUE)

        assert raised.value.message == f"{subset!s} is written partly: 1 of 1 Arrays failed, the others are written"
        assert len(raised.value.exceptions) == 1
        assert raised.value.exceptions[0].startswith(repr(error))
        assert create.calls == 1
        assert lookup.call_count == lookups
        expected = np.full(RACE_CELLS, np.nan)
        if winner == WINNER_WRITES:
            expected[WINNER_CELLS] = WINNER_VALUE
        assert np.array_equal(race_varray[:].read(), expected, equal_nan=True)
        assert len(self.arrays_of(race_varray)) == (1 if winner == WINNER_WRITES else 0)

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("cells", [LOSER_CELLS, WINNER_CELLS, np.index_exp[:]])
    def test_write_without_a_race_creates_the_array_once(
        self, race_varray: VArray, cells: Slice, mocker: MockerFixture
    ):
        """A writer alone creates the missing Array once, looks for it twice, and writes its cells."""
        subset: VSubset = race_varray[cells]
        adapter = subset._VSubset__array_adapter
        create = mocker.spy(adapter, "create")
        lookup = mocker.spy(adapter, "get_id_by_primary_attributes")

        assert subset.update(LOSER_VALUE) is None

        assert create.call_count == 1
        assert lookup.call_count == 2
        expected = np.full(RACE_CELLS, np.nan)
        expected[cells] = LOSER_VALUE
        assert np.array_equal(race_varray[:].read(), expected, equal_nan=True)
        assert len(self.arrays_of(race_varray)) == 1

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize(
        ("missed", "lookups"),
        [
            (0, 1),  # found by the first look: no creation lock
            (1, 2),  # created by another writer while this one waited for the creation lock: found under it
        ],
    )
    def test_existing_array_is_written_without_a_creation(
        self, race_varray: VArray, missed: int, lookups: int, mocker: MockerFixture
    ):
        """An Array that exists is written and never created again; the cells written before stay."""
        race_varray[WINNER_CELLS].update(WINNER_VALUE)
        subset: VSubset = race_varray[LOSER_CELLS]
        adapter = subset._VSubset__array_adapter
        look = MissedLooks(adapter.get_id_by_primary_attributes, missed)
        mocker.patch.object(adapter, "get_id_by_primary_attributes", side_effect=look)
        create = mocker.spy(adapter, "create")

        assert subset.update(LOSER_VALUE) is None

        create.assert_not_called()
        assert look.calls == lookups
        expected = np.full(RACE_CELLS, np.nan)
        expected[WINNER_CELLS] = WINNER_VALUE
        expected[LOSER_CELLS] = LOSER_VALUE
        assert np.array_equal(race_varray[:].read(), expected, equal_nan=True)
        assert len(self.arrays_of(race_varray)) == 1
