import os
import re

from multiprocessing import Event, Process
from pathlib import Path
from threading import get_native_id
from time import sleep
from uuid import UUID, uuid4

import numpy as np
import pytest

from deker_local_adapters import LocalArrayAdapter
from pytest_mock import MockerFixture

from deker.arrays import Array, VArray
from deker.client import Client
from deker.collection import Collection
from deker.errors import DekerLockError, DekerMemoryError
from deker.locks import (
    Flock,
    ReadArrayLock,
    WriteArrayLock,
    WriteVarrayLock,
    _check_write_locks,
)
from deker.schemas import ArraySchema, DimensionSchema
from deker.tools import get_main_path
from deker.types import LocksExtensions


def make_read_lock(filepath: str, array_id: UUID, file_created: Event, error_raised: Event = None):
    """Function to be executed in different process.

    :param filepath: Path to file (hdf, tiff, etc)
    """
    path = Path(filepath)
    lock = path.parent / (
        f"{array_id}:"
        f"{uuid4()}:"
        f"{os.getpid()}:"
        f"{get_native_id()}"
        f"{LocksExtensions.array_read_lock.value}"
    )
    open(lock, "w").close()
    file_created.set()

    # If error_raised wasn't passed, we just sleep small amount of time
    if not error_raised:
        sleep(1)
    else:
        error_raised.wait()

    lock.unlink()


# Process IDs for the names of VArray write lock files that belong to other processes
FOREIGN_PIDS = [
    pytest.param("1{pid}", id="own PID with a digit in front"),
    pytest.param("9{pid}", id="own PID with another digit in front"),
    pytest.param("{pid}{pid}", id="own PID twice"),
    pytest.param("10{pid}", id="own PID with two digits in front"),
    pytest.param("{pid}0", id="own PID with a digit behind"),
    pytest.param("0", id="PID that has nothing in common"),
]


# Process IDs: the current one and another one, which holds a VArray write lock
OTHER_PIDS = [
    pytest.param(1, 11, id="own 1, other 11"),
    pytest.param(1, 21, id="own 1, other 21"),
    pytest.param(1, 101, id="own 1, other 101"),
    pytest.param(7, 17, id="own 7, other 17"),
    pytest.param(12, 112, id="own 12, other 112"),
    pytest.param(123, 4123, id="own 123, other 4123"),
    pytest.param(123, 123123, id="own 123, other 123123"),
    pytest.param(123, 23, id="own 123, other 23"),
    pytest.param(123, 3, id="own 123, other 3"),
    pytest.param(123, 12, id="own 123, other 12"),
    pytest.param(123, 1230, id="own 123, other 1230"),
    pytest.param(123, 1234, id="own 123, other 1234"),
    pytest.param(123, 321, id="own 123, other 321"),
]

# Process IDs of different length for the current process
OWN_PIDS = [1, 7, 12, 123, 4194304]


def varray_lock_name(array_id: str, pid: str) -> str:
    """Returns the name of the file that marks an Array as locked by a VArray write of a process.

    :param array_id: ID of the Array
    :param pid: ID of the process that holds the lock; ``{pid}`` in it stands for the current process ID
    """
    return f"{array_id}.hdf5:{pid.format(pid=os.getpid())}{LocksExtensions.varray_lock.value}"


def array_dir(array: Array) -> Path:
    """Returns the directory with the data file of the Array.

    :param array: Array object
    """
    adapter = array._adapter
    return get_main_path(array.id, adapter.collection_path / adapter.data_dir)


def first_array(varray: VArray) -> Array:
    """Returns one of the Arrays that keep the data of the VArray.

    :param varray: VArray with data
    """
    return next(iter(varray._VArray__collection.arrays))


def varray_lock_files(varray: VArray) -> list[Path]:
    """Returns all the VArray write lock files in the collection of the VArray.

    :param varray: VArray object
    """
    pattern = f"*{LocksExtensions.varray_lock.value}"
    return sorted(varray._VArray__collection.path.rglob(pattern))


@pytest.fixture()
def short_wait_for_unlock(mocker: MockerFixture, inserted_varray: VArray) -> None:
    """Makes a VArray write wait for the release of a lock for a split second instead of a minute.

    :param mocker: mocker fixture
    :param inserted_varray: VArray with data
    """
    config = inserted_varray._VArray__array_adapter.ctx.config
    mocker.patch.object(config, "write_lock_timeout", 0.05)
    mocker.patch.object(config, "write_lock_check_interval", 0.01)


class TestCheckWriteLocks:
    """Class for testing the search of VArray write lock files next to an Array."""

    @pytest.mark.parametrize(
        "other_files",
        [
            pytest.param([], id="empty directory"),
            pytest.param(["{id}.hdf5"], id="data file"),
            pytest.param(
                ["{id}:{uuid}:{pid}:1{array_read_lock}"], id="read lock of the current process"
            ),
            pytest.param(
                ["{id}:{uuid}:1{pid}:1{array_read_lock}"], id="read lock of another process"
            ),
            pytest.param(
                [
                    "{id}.hdf5",
                    "{id}:{uuid}:{pid}:1{array_read_lock}",
                    "{id}:{uuid}:7:2{array_read_lock}",
                ],
                id="data file and read locks",
            ),
        ],
    )
    def test_check_write_locks_finds_nothing(self, tmp_path: Path, other_files: list):
        """Tests that files other than VArray write lock files are not taken for a lock.

        :param tmp_path: temporary directory of the test
        :param other_files: templates of the names of the files in the directory
        """
        array_id = str(uuid4())
        for name in other_files:
            name = name.format(
                id=array_id,
                uuid=uuid4(),
                pid=os.getpid(),
                array_read_lock=LocksExtensions.array_read_lock.value,
            )
            (tmp_path / name).touch()

        assert _check_write_locks(tmp_path, array_id) is False

    def test_check_write_locks_finds_own_lock(self, tmp_path: Path):
        """Tests that the lock file of the current process is found as own.

        :param tmp_path: temporary directory of the test
        """
        array_id = str(uuid4())
        (tmp_path / f"{array_id}.hdf5").touch()
        (tmp_path / varray_lock_name(array_id, "{pid}")).touch()

        assert _check_write_locks(tmp_path, array_id) is True

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_check_write_locks_refuses_foreign_lock(self, tmp_path: Path, pid: str):
        """Tests that the lock file of another process is refused, whatever its PID ends with.

        :param tmp_path: temporary directory of the test
        :param pid: ID of the process that holds the lock
        """
        array_id = str(uuid4())
        lock_name = varray_lock_name(array_id, pid)
        (tmp_path / lock_name).touch()

        with pytest.raises(
            DekerLockError, match=re.escape(f"Array {array_id} is locked with {lock_name}")
        ):
            _check_write_locks(tmp_path, array_id)

    @pytest.mark.parametrize("own_pid", OWN_PIDS)
    def test_check_write_locks_finds_lock_of_same_pid(
        self, tmp_path: Path, mocker: MockerFixture, own_pid: int
    ):
        """Tests that a lock file is found as own when its PID is exactly the current process ID.

        :param tmp_path: temporary directory of the test
        :param mocker: mocker fixture
        :param own_pid: ID of the current process
        """
        mocker.patch.object(os, "getpid", return_value=own_pid)
        array_id = str(uuid4())
        (tmp_path / varray_lock_name(array_id, str(own_pid))).touch()

        assert _check_write_locks(tmp_path, array_id) is True

    @pytest.mark.parametrize(("own_pid", "other_pid"), OTHER_PIDS)
    def test_check_write_locks_refuses_lock_of_other_pid(
        self, tmp_path: Path, mocker: MockerFixture, own_pid: int, other_pid: int
    ):
        """Tests that a lock file is refused when its PID only resembles the current process ID.

        :param tmp_path: temporary directory of the test
        :param mocker: mocker fixture
        :param own_pid: ID of the current process
        :param other_pid: ID of the process that holds the lock
        """
        mocker.patch.object(os, "getpid", return_value=own_pid)
        array_id = str(uuid4())
        lock_name = varray_lock_name(array_id, str(other_pid))
        (tmp_path / lock_name).touch()

        with pytest.raises(
            DekerLockError, match=re.escape(f"Array {array_id} is locked with {lock_name}")
        ):
            _check_write_locks(tmp_path, array_id)

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    @pytest.mark.parametrize(
        "own_lock_goes_first",
        [
            pytest.param(True, id="own lock file is met first"),
            pytest.param(False, id="foreign lock file is met first"),
        ],
    )
    def test_check_write_locks_refuses_foreign_lock_next_to_own(
        self, tmp_path: Path, mocker: MockerFixture, own_lock_goes_first: bool, pid: str
    ):
        """Tests that the lock file of another process is refused even if the current process has its own one.

        The order in which the directory gives its files away shall not change the result.

        :param tmp_path: temporary directory of the test
        :param mocker: mocker fixture
        :param own_lock_goes_first: the order of the lock files in the directory
        :param pid: ID of the process that holds the foreign lock
        """
        array_id = str(uuid4())
        own_lock = tmp_path / varray_lock_name(array_id, "{pid}")
        foreign_lock = tmp_path / varray_lock_name(array_id, pid)
        own_lock.touch()
        foreign_lock.touch()
        files = [own_lock, foreign_lock] if own_lock_goes_first else [foreign_lock, own_lock]
        mocker.patch.object(Path, "iterdir", return_value=files)

        with pytest.raises(
            DekerLockError, match=re.escape(f"Array {array_id} is locked with {foreign_lock.name}")
        ):
            _check_write_locks(tmp_path, array_id)

    def test_array_is_read_under_own_varray_lock(self, inserted_array: Array):
        """Tests that an Array is read while the current process holds its VArray write lock.

        :param inserted_array: Array with data
        """
        expected = inserted_array[:].read()
        lock = array_dir(inserted_array) / varray_lock_name(inserted_array.id, "{pid}")
        lock.touch()
        try:
            assert (inserted_array[:].read() == expected).all()
        finally:
            lock.unlink()

    def test_array_is_updated_under_own_varray_lock(self, inserted_array: Array):
        """Tests that an Array is updated while the current process holds its VArray write lock.

        :param inserted_array: Array with data
        """
        expected = inserted_array[:].read() + 1
        lock = array_dir(inserted_array) / varray_lock_name(inserted_array.id, "{pid}")
        lock.touch()
        try:
            inserted_array[:].update(expected)
        finally:
            lock.unlink()

        assert (inserted_array[:].read() == expected).all()

    def test_array_is_cleared_under_own_varray_lock(self, inserted_array: Array):
        """Tests that an Array is cleared while the current process holds its VArray write lock.

        :param inserted_array: Array with data
        """
        lock = array_dir(inserted_array) / varray_lock_name(inserted_array.id, "{pid}")
        lock.touch()
        try:
            inserted_array[:].clear()
        finally:
            lock.unlink()

        assert np.isnan(inserted_array[:].read()).all()

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_array_is_not_read_under_foreign_varray_lock(self, inserted_array: Array, pid: str):
        """Tests that an Array is not read while another process holds its VArray write lock.

        :param inserted_array: Array with data
        :param pid: ID of the process that holds the lock
        """
        lock = array_dir(inserted_array) / varray_lock_name(inserted_array.id, pid)
        lock.touch()
        try:
            with pytest.raises(DekerLockError, match=re.escape(lock.name)):
                inserted_array[:].read()
        finally:
            lock.unlink()

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_array_is_not_updated_under_foreign_varray_lock(self, inserted_array: Array, pid: str):
        """Tests that an Array is not updated while another process holds its VArray write lock.

        :param inserted_array: Array with data
        :param pid: ID of the process that holds the lock
        """
        expected = inserted_array[:].read()
        lock = array_dir(inserted_array) / varray_lock_name(inserted_array.id, pid)
        lock.touch()
        try:
            with pytest.raises(DekerLockError, match=re.escape(lock.name)):
                inserted_array[:].update(expected + 1)
        finally:
            lock.unlink()

        assert (inserted_array[:].read() == expected).all()

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_array_is_not_cleared_under_foreign_varray_lock(self, inserted_array: Array, pid: str):
        """Tests that an Array is not cleared while another process holds its VArray write lock.

        :param inserted_array: Array with data
        :param pid: ID of the process that holds the lock
        """
        expected = inserted_array[:].read()
        lock = array_dir(inserted_array) / varray_lock_name(inserted_array.id, pid)
        lock.touch()
        try:
            with pytest.raises(DekerLockError, match=re.escape(lock.name)):
                inserted_array[:].clear()
        finally:
            lock.unlink()

        assert (inserted_array[:].read() == expected).all()

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_vsubset_is_not_read_under_foreign_varray_lock(self, inserted_varray: VArray, pid: str):
        """Tests that a VSubset is not read while another process holds the VArray write lock of its Array.

        :param inserted_varray: VArray with data
        :param pid: ID of the process that holds the lock
        """
        array = first_array(inserted_varray)
        lock = array_dir(array) / varray_lock_name(array.id, pid)
        lock.touch()
        try:
            with pytest.raises(DekerLockError, match=re.escape(lock.name)):
                inserted_varray[:].read()
        finally:
            lock.unlink()

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_vsubset_is_not_updated_under_foreign_varray_lock(
        self, inserted_varray: VArray, short_wait_for_unlock: None, pid: str
    ):
        """Tests that a VSubset is not updated while another process holds the VArray write lock of its Array.

        No Array is changed, the foreign lock file stays and no lock file of the current process is left.

        :param inserted_varray: VArray with data
        :param short_wait_for_unlock: makes the write wait for the release of a lock for a split second
        :param pid: ID of the process that holds the lock
        """
        expected = inserted_varray[:].read()
        array = first_array(inserted_varray)
        lock = array_dir(array) / varray_lock_name(array.id, pid)
        lock.touch()
        try:
            with pytest.raises(DekerLockError):
                inserted_varray[:].update(expected + 1)
            assert varray_lock_files(inserted_varray) == [lock]
        finally:
            lock.unlink()

        assert (inserted_varray[:].read() == expected).all()

    @pytest.mark.parametrize("pid", FOREIGN_PIDS)
    def test_vsubset_is_not_cleared_under_foreign_varray_lock(
        self, inserted_varray: VArray, short_wait_for_unlock: None, pid: str
    ):
        """Tests that a VSubset is not cleared while another process holds the VArray write lock of its Array.

        No Array is changed, the foreign lock file stays and no lock file of the current process is left.

        :param inserted_varray: VArray with data
        :param short_wait_for_unlock: makes the write wait for the release of a lock for a split second
        :param pid: ID of the process that holds the lock
        """
        expected = inserted_varray[:].read()
        array = first_array(inserted_varray)
        lock = array_dir(array) / varray_lock_name(array.id, pid)
        lock.touch()
        try:
            with pytest.raises(DekerLockError):
                inserted_varray[:].clear()
            assert varray_lock_files(inserted_varray) == [lock]
        finally:
            lock.unlink()

        assert (inserted_varray[:].read() == expected).all()

    def test_varray_write_lock_file_name(
        self, inserted_varray: VArray, write_varray_lock: WriteVarrayLock
    ):
        """Tests the name of the lock file a VArray write puts next to an Array and that release removes it.

        :param inserted_varray: VArray with data
        :param write_varray_lock: lock of a write into the whole VArray
        """
        array = first_array(inserted_varray)
        data_file = array_dir(array) / f"{array.id}.hdf5"
        lock_file = array_dir(array) / varray_lock_name(array.id, "{pid}")

        flock = write_varray_lock.check_locks_for_array_and_set_flock(data_file)
        write_varray_lock.locks = [(flock, data_file)]
        try:
            assert lock_file.exists()
            assert [
                f.name for f in array_dir(array).iterdir() if f.name.endswith(".varraylock")
            ] == [lock_file.name]
        finally:
            write_varray_lock.release()

        assert not lock_file.exists()


class TestReadArrayLock:
    """Test if ReadArraylock creates lock file on reading, and we cannot write into it."""

    def test_read_lock_check_type_ok(self, array: Array, local_array_adapter):
        """Test if check of type is working properly on right cases."""

        lock = ReadArrayLock()
        lock.instance = local_array_adapter
        lock.check_type()

    def test_read_lock_check_type_fail(self):
        """Test if check of type is working properly on wrong cases."""

        class Mock:
            def mock(self, *args, **kwargs):
                pass

        with pytest.raises(TypeError):
            instance = Mock()
            lock = ReadArrayLock(instance.mock())
            lock.instance = instance
            lock.check_type()

    def test_read_array_lock_path(
        self,
        read_array_lock: ReadArrayLock,
        inserted_array: Array,
        local_array_adapter: LocalArrayAdapter,
    ):
        """Check if read_array_lock.get_path method works correctly."""
        dir_path = get_main_path(
            inserted_array.id, local_array_adapter.collection_path / local_array_adapter.data_dir
        )

        pattern = re.compile(
            str(
                dir_path
                / (
                    f"{inserted_array.id}:"
                    ".*:"
                    f"{os.getpid()}:"
                    f"{get_native_id()}"
                    f"{LocksExtensions.array_read_lock.value}"
                )
            )
        )
        read_array_lock.args = []
        read_array_lock.kwargs = {"array": inserted_array}
        assert pattern.match(str(read_array_lock.get_path()))

    def test_read_array_check_existing_lock(
        self,
        read_array_lock: ReadArrayLock,
        inserted_array: Array,
        local_array_adapter: LocalArrayAdapter,
    ):
        """Check correctness of check_existing_lock method"""
        dir_path = get_main_path(
            inserted_array.id, local_array_adapter.collection_path / local_array_adapter.data_dir
        )
        hdf_path = dir_path / (inserted_array.id + local_array_adapter.file_ext)
        with Flock(hdf_path):
            with pytest.raises(DekerLockError):
                read_array_lock.kwargs = {"array": inserted_array}
                read_array_lock.check_existing_lock(
                    func_args=[], func_kwargs={"array": inserted_array}
                )

    def test_read_array_locks_create_files(
        self,
        read_array_lock: ReadArrayLock,
        local_array_adapter: LocalArrayAdapter,
        mocker: MockerFixture,
        inserted_array,
    ):
        """Test if read array lock creates lock files."""

        # Mock uuid to make path the same
        uuid = uuid4()
        mocker.patch("deker.locks.uuid4", lambda: uuid)

        # Get path of the file that should be created
        read_array_lock.kwargs = {"array": inserted_array}
        filepath = read_array_lock.get_path()

        # Mocked method to test
        def check_file(self, *args, **kwargs):
            """Check if file was created"""
            assert filepath.exists()

        func = read_array_lock(check_file)

        # Call BaseLock
        func(local_array_adapter, inserted_array)


class TestWriteArrayLock:
    """Test if WriteArrayLock creates lock file on reading, and we cannot write into it."""

    def test_write_array_lock_check_type_ok(self, array: Array, local_array_adapter):
        """Test if check of type is working properly on right cases."""

        lock = WriteArrayLock()
        lock.instance = local_array_adapter
        lock.check_type()

    def test_write_array_lock_check_type_fail(self):
        """Test if check of type is working properly on wrong cases."""

        class Mock:
            def mock(self, *args, **kwargs):
                pass

        with pytest.raises(TypeError):
            instance = Mock()
            lock = WriteArrayLock(instance.mock())
            lock.instance = instance
            lock.check_type()

    def test_write_array_lock_lock_path(
        self,
        write_array_lock: WriteArrayLock,
        inserted_array: Array,
        local_array_adapter: LocalArrayAdapter,
    ):
        """Check correctness of get_path method."""
        dir_path = get_main_path(
            inserted_array.id, local_array_adapter.collection_path / local_array_adapter.data_dir
        )
        hdf_path = dir_path / (inserted_array.id + local_array_adapter.file_ext)
        write_array_lock.kwargs = {"array": inserted_array}
        assert hdf_path == write_array_lock.get_path()

    def test_write_array_lock_check_existing_lock_no_read_locks(
        self,
        write_array_lock: WriteArrayLock,
        inserted_array: Array,
        local_array_adapter: LocalArrayAdapter,
        mocker: MockerFixture,
    ):
        """Check correctness of check_existing_lock method."""
        # Mock acquire as we do not want to lock file here.
        acquire = mocker.patch.object(write_array_lock, "acquire", autospec=True)
        release = mocker.patch.object(write_array_lock, "release", autospec=True)
        write_array_lock.kwargs = {"array": inserted_array}
        write_array_lock.check_existing_lock(func_args=[], func_kwargs={"array": inserted_array})
        acquire.assert_called()
        release.assert_not_called()

    def test_write_array_lock_check_existing_lock_read_locks_success(
        self,
        write_array_lock: WriteArrayLock,
        inserted_array: Array,
        local_array_adapter: LocalArrayAdapter,
        mocker: MockerFixture,
    ):
        """Check correctness of check_existing_lock method."""
        file_created = Event()

        # Mock acquire as we do not want to lock file here.
        mocker.patch.object(
            write_array_lock, "acquire", lambda *a, **kw: file_created.wait(10), spec=True
        )
        release = mocker.patch.object(write_array_lock, "release", autospec=True)

        # Make read lock
        write_array_lock.kwargs = {"array": inserted_array}
        filepath = write_array_lock.get_path()
        process = Process(target=make_read_lock, args=(filepath, inserted_array.id, file_created))
        process.start()

        write_array_lock.check_existing_lock(func_args=[], func_kwargs={"array": inserted_array})

        release.assert_not_called()
        process.kill()

    def test_write_array_lock_check_existing_lock_read_locks_fail(
        self,
        write_array_lock: WriteArrayLock,
        inserted_array: Array,
        local_array_adapter: LocalArrayAdapter,
        mocker: MockerFixture,
    ):
        """Test if checking existing lock fails with timeout."""
        file_created = Event()

        # Set lock timeout to wait minimal amount of time
        mocker.patch.object(write_array_lock.instance.ctx.config, "write_lock_timeout", 1)

        # Mock acquire with signal to start locking properly
        mocker.patch.object(
            write_array_lock, "acquire", lambda *a, **kw: file_created.wait(10), spec=True
        )
        release = mocker.patch.object(write_array_lock, "release", autospec=True)

        # Make read lock
        write_array_lock.kwargs = {"array": inserted_array}
        filepath = write_array_lock.get_path()
        process = Process(target=make_read_lock, args=(filepath, inserted_array.id, file_created))
        process.start()

        # Call check existing
        with pytest.raises(DekerLockError):
            write_array_lock.kwargs = {"array": inserted_array}
            write_array_lock.check_existing_lock(
                func_args=[], func_kwargs={"array": inserted_array}
            )

        # If error raised, close process.
        release.assert_called()

        process.kill()


class TestWriteVarrayLock:
    def test_write_varray_lock_check_type_ok(self, varray: VArray):
        subset = varray[:]
        lock = WriteVarrayLock()
        lock.instance = subset
        lock.check_type()

    def test_write_varray_skip(self, mocker: MockerFixture, inserted_varray: VArray):
        acquire = mocker.patch.object(WriteVarrayLock, "acquire")
        subset = inserted_varray[:]

        class Mock:
            def mock(self, *args, **kwargs):
                pass

        mocker.patch.object(subset, "_VSubset__adapter", Mock())
        lock = WriteVarrayLock()
        lock.instance = subset
        lock.check_type()
        assert lock.skip_lock

        get_result = mocker.patch.object(lock, "get_result")
        lock._inner_method_logic(lock, (), {}, subset.clear)
        acquire.assert_not_called()
        get_result.assert_called()

    def test_write_array_lock_check_type_fail(self):
        """Test if check of type is working properly on wrong cases."""

        class Mock:
            def mock(self, *args, **kwargs):
                pass

        with pytest.raises(TypeError):
            mock = Mock()
            lock = WriteVarrayLock()
            lock.instance = mock
            lock.check_type()

    def test_check_get_path(
        self,
        inserted_varray: VArray,
        varray_collection: Collection,
        local_varray_adapter,
        write_varray_lock: WriteVarrayLock,
    ):
        """Test getting path of write varray lock."""
        path = get_main_path(
            inserted_varray.id, varray_collection.path / local_varray_adapter.data_dir
        ) / (inserted_varray.id + local_varray_adapter.file_ext)
        write_varray_lock.kwargs = {"array": inserted_varray}
        assert path == write_varray_lock.get_path()

    def test_check_existing_locks_fail(
        self,
        mocker: MockerFixture,
        write_varray_lock,
        varray_collection: Collection,
        inserted_varray: VArray,
    ):
        """
        Deker checks for each affected Array if Array read and write lock count == 0
        If Array read or write lock count > 0, Deker sleeps for WRITE_LOCK_CHECK_INTERVAL
        and repeats this check until WRITE_LOCK_TIMEOUT has passed since the first check attempt.
        In case WRITE_LOCK_TIMEOUT passed and Array read or write lock count still > 0,
        Deker decrements write lock count for VArray and write locks that it has incremented
        on affected Arrays and returns lock error
        Array read and write lock count == 0, Deker increments its write lock count

        :return:
        """
        file_created = Event()
        error_raised = Event()

        release = mocker.patch.object(write_varray_lock, "release", autospec=True)

        # Set lock timeout to wait minimal amount of time
        mocker.patch.object(
            write_varray_lock.instance._VSubset__array_adapter.ctx.config, "write_lock_timeout", 1
        )
        processes = []
        # Make read lock
        for array in varray_collection.arrays:
            adapter = array._Array__adapter
            filepath = adapter._get_main_path_to_file(array)
            # We don't use pool here, as we should keep state of locks
            process = Process(
                target=make_read_lock, args=(filepath, array.id, file_created, error_raised)
            )
            process.start()
            processes.append(process)

        file_created.wait()

        # Call check existing
        with pytest.raises(DekerLockError):
            write_varray_lock.check_existing_lock(func_args=[], func_kwargs={})

        # If error raised, close process.
        error_raised.set()
        release.assert_called()

        for process in processes:
            process.kill()

    def test_check_existing_locks_success(
        self,
        mocker: MockerFixture,
        write_varray_lock,
        varray_collection: Collection,
        inserted_varray: VArray,
    ):
        """
        Deker checks for each affected Array if Array read and write lock count == 0
        If Array read or write lock count > 0, Deker sleeps for WRITE_LOCK_CHECK_INTERVAL
        and repeats this check until WRITE_LOCK_TIMEOUT has passed since the first check attempt.
        In case WRITE_LOCK_TIMEOUT passed and Array read or write lock count still > 0,
        Deker decrements write lock count for VArray and write locks that it has incremented
        on affected Arrays and returns lock error
        Array read and write lock count == 0, Deker increments its write lock count
        """
        file_created = Event()
        error_raised = Event()

        release = mocker.patch.object(write_varray_lock, "release", autospec=True)

        # Set lock timeout to wait minimal amount of time
        mocker.patch.object(
            write_varray_lock.instance._VSubset__array_adapter.ctx.config, "write_lock_timeout", 1
        )
        processes = []
        # Make read lock
        for array in varray_collection.arrays:
            adapter = array._Array__adapter
            filepath = adapter._get_main_path_to_file(array)
            # We don't use pool here, as we should keep state of locks
            process = Process(
                target=make_read_lock, args=(filepath, array.id, file_created, error_raised)
            )
            process.start()
            processes.append(process)

        file_created.wait()

        # Call check existing
        with pytest.raises(DekerLockError):
            write_varray_lock.check_existing_lock(func_args=[], func_kwargs={})

        # If error raised, close process.
        error_raised.set()
        release.assert_called()

        for process in processes:
            process.kill()


class TestCollectionLock:
    def test_lock_deletes_after_memory_error(self, client: Client, collection_adapter):
        schema = ArraySchema(
            dimensions=[
                DimensionSchema(name="x", size=100000),
                DimensionSchema(name="y", size=100000),
            ],
            dtype=float,
        )
        col_name = "memory_excess_dict"
        with pytest.raises(DekerMemoryError):
            client.create_collection(col_name, schema)
        assert not (
            collection_adapter.collections_resource
            / f"{col_name}{LocksExtensions.collection_lock.value}"
        ).exists()


if __name__ == "__main__":
    pytest.main()
