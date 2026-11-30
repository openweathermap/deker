# deker - multidimensional arrays storage engine
# Copyright (C) 2023-2026  Openweather Ltd.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

import os

from collections.abc import Callable, Sequence
from pathlib import Path
from threading import Lock
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    TypeVar,
    Union,
)

from cantok import AbstractToken
from deker_tools.cancel import resolve_timeout
from deker_tools.typings import Sentinel, SentinelType, is_sentinel

from deker.ABC.base_locks import BaseLock, wait_for_unlock
from deker.errors import DekerInstanceNotExistsError, DekerLockError
from deker.flock import Flock
from deker.tools.path import check_storage_directory, get_main_path, raise_not_found

if TYPE_CHECKING:
    from deker.ABC.base_adapters import BaseVArrayAdapter
    from deker.ABC.base_array import BaseArray
    from deker.arrays import Array, VArray
    from deker.collection import Collection

ArrayFromArgs = Union[Path, Union["Array", "VArray"]]
T = TypeVar("T", bound=Union[Path, "BaseArray"])


class LockWithArrayMixin(Generic[T]):
    """Mixin of the locks of arrays: finds the array among the arguments of the decorated adapter method.

    It also takes the flock on the main file of the array, making sure the file held is the one at the path.
    """

    args: Sequence[Any]
    kwargs: dict[str, Any]
    instance: Any

    @property
    def array_id(self) -> str:
        """Get the id of the array: from the ``Array`` object, or from the name of the path to its file."""
        # Get instance of the array
        if isinstance(self.array, Path):
            path = self.array
            id_ = path.name.split(".")[0]
        else:
            id_ = self.array.id
        return id_

    @property
    def array(self) -> T:
        """Get the array of the decorated call: the ``array`` keyword argument or the first positional one."""
        array = self.kwargs.get("array") or self.args[1]  # zero arg is 'self'
        return array

    @property
    def dir_path(self) -> Path:
        """Get the directory of the main file of the array."""
        return get_main_path(self.array_id, self.instance.collection_path / self.instance.data_dir)

    def _flock(self, path: Path, shared: bool = False) -> Flock:
        """Take the flock on the main file and make sure the file held is the one at the path.

        A file replaced between its opening and the flock is locked again at the path.

        :param path: path to the main file
        :param shared: take a shared flock instead of an exclusive one
        :returns: the held flock
        :raises DekerLockError: if the file is held by another holder
        :raises DekerInstanceNotExistsError: if the file does not exist, or is gone once the flock is taken
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        while True:
            lock = Flock(path, shared)
            try:
                lock.acquire()
            except FileNotFoundError:
                raise_not_found(path, self.instance.collection_path.parent)
            try:
                at_path = os.path.samestat(os.fstat(lock.descriptor), os.stat(path))
            except FileNotFoundError:
                lock.release()
                raise_not_found(path, self.instance.collection_path.parent)
            if at_path:
                return lock
            lock.release()


class ReadArrayLock(LockWithArrayMixin[ArrayFromArgs], BaseLock):
    """Read lock for Array: a shared flock on the main file, held from acquire to release.

    The lock lives in the kernel: a reader that dies holds nothing, and no file is left behind.
    Several readers share the file; a writer, which takes it exclusively, waits for them to leave
    and keeps new readers out while it writes.
    """

    ALLOWED_TYPES = ["LocalArrayAdapter"]

    def get_path(self) -> Path:
        """Get path to the main file of the array, which is the file the shared lock is taken on."""
        path = self.dir_path / (self.array_id + self.instance.file_ext)
        self.logger.debug("Got path for array.id %s lock file: %s", self.array_id, path)
        return path

    def acquire(self, path: Path | None) -> None:
        """Take the shared flock on the main file.

        :param path: path to the main file
        :raises DekerLockError: if the file is held exclusively by a writer
        :raises DekerInstanceNotExistsError: if the file does not exist
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        if path is None:  # pragma: no cover
            raise DekerLockError(f"{self.__class__.__name__} has no path to lock")
        try:
            lock = self._flock(path, shared=True)
        except DekerLockError:
            raise DekerLockError(f"Array {self.array_id} is locked for update operation, cannot be read.")
        self.lock = lock
        self.logger.debug("Acquired shared lock for %s", path)


class WaitingReadArrayLock(ReadArrayLock):
    """Read lock that waits for the writer of the main file, up to the timeout of the call.

    The same shared flock as the read lock, for a reader that is not refused by a short write: readers never
    stop it, a writer is waited for. The wait takes the flock before the decorated call, so the second acquire
    of the decorator takes nothing.
    """

    def check_existing_lock(self, func_args: Sequence, func_kwargs: dict) -> None:  # noqa: ARG002
        """Take the shared flock, waiting for the writer to leave.

        :param func_args: arguments of method call
        :param func_kwargs: keyword arguments of method call: ``timeout`` and ``token`` of the operation
        :raises DekerLockError: if the writer does not release the file within the timeout of the operation
        :raises TokenCancelledError: if the operation is cancelled while it waits
        :raises DekerInstanceNotExistsError: if the file does not exist; nothing is waited for
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        self._wait_and_acquire(func_kwargs, f"{self.array} is locked by a writer")

    def acquire(self, path: Path | None) -> None:
        """Take the shared flock on the main file, unless the wait has taken it already.

        :param path: path to the main file
        :raises DekerLockError: if the file is held exclusively by a writer
        :raises DekerInstanceNotExistsError: if the file does not exist
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        if not self.lock:
            super().acquire(path)


class ClearingArrayLock(LockWithArrayMixin["Array"], BaseLock):
    """Lock of the full clearing of an Array: an exclusive flock on the directory of its main file.

    The full clearing replaces the main file while it holds the file shared, so two full clearings would both hold
    it and replace it one after another. They take this lock first, then the shared one: the directory is the own
    directory of the Array, which nothing else locks, so the readers and the writers never wait for it, and the
    deletion takes no lock. The lock waits for another full clearing up to the timeout of the call.
    """

    ALLOWED_TYPES = ["LocalArrayAdapter"]

    def get_path(self) -> Path:
        """Get the directory of the main file of the Array, which is the directory the lock is taken on."""
        return self.dir_path

    def acquire(self, path: Path | None) -> None:
        """Take the exclusive flock on the directory, unless the wait has taken it already.

        :param path: the directory of the main file
        :raises DekerLockError: if another full clearing holds the directory
        :raises DekerInstanceNotExistsError: if the directory does not exist
        :raises DekerCollectionNotExistsError: if the collection is deleted
        :raises DekerCriticalError: if the collections directory of the storage does not exist
        """
        if self.lock or path is None:
            return
        lock = Flock(path)
        try:
            lock.acquire()
        except FileNotFoundError:
            raise_not_found(path, self.instance.collection_path.parent)
        self.lock = lock

    def check_existing_lock(self, func_args: Sequence, func_kwargs: dict) -> None:  # noqa: ARG002
        """Take the exclusive flock on the directory, waiting for another full clearing to leave.

        :param func_args: arguments of method call
        :param func_kwargs: keyword arguments of method call: ``timeout`` and ``token`` of the operation
        :raises DekerLockError: if the directory is not released within the timeout of the operation
        :raises TokenCancelledError: if the operation is cancelled while it waits
        :raises DekerInstanceNotExistsError: if the directory does not exist; nothing is waited for
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        self._wait_and_acquire(func_kwargs, f"{self.array} is locked by another clearing")


class WriteArrayLock(LockWithArrayMixin["Array"], BaseLock):
    """Write lock for Array: an exclusive flock on the main file, held from acquire to release.

    The writer waits for the readers of the file to leave and keeps everybody out while it writes.
    A VArray writes its Arrays through this lock, one Array at a time, so two VArray writers of different
    Arrays never wait for each other and a writer that dies holds nothing and leaves no file behind.
    """

    ALLOWED_TYPES = ["LocalArrayAdapter"]

    def get_path(self) -> Path:
        """Get path to the main file of the array, which is the file the exclusive lock is taken on."""
        path = self.dir_path / (self.array_id + self.instance.file_ext)
        self.logger.debug("Got path for array.id %s lock file: %s", self.array.id, path)
        return path

    def acquire(self, path: Path | None) -> None:
        """Take the exclusive flock on the main file, unless the lock is held already.

        :param path: path to the main file
        :raises DekerLockError: if the file is held by another holder
        :raises DekerInstanceNotExistsError: if the file does not exist
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        if not self.lock and path:
            self.lock = self._flock(path)

    def check_existing_lock(self, func_args: Sequence, func_kwargs: dict) -> None:  # noqa: ARG002
        """Take the exclusive flock, waiting for the readers and the writers to leave.

        :param func_args: arguments of method call
        :param func_kwargs: keyword arguments of method call: ``timeout`` and ``token`` of the operation
        :raises DekerLockError: if the file is not released within the timeout of the operation
        :raises DekerInstanceNotExistsError: if the file does not exist; nothing is waited for
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        self._wait_and_acquire(func_kwargs, f"{self.array} is locked by its readers or a writer")


class ArrayCreationLock:
    """Lock held while a missing ``Array`` of a ``VArray`` is created.

    Two writers of a fresh VArray would otherwise both find the Array missing and create two files for one
    position. The lock is an exclusive flock on the directory of the main file of the VArray (the file itself
    is replaced by every update of the custom attributes, the directory stays), so it works across processes
    and containers on one storage and dies with its holder; the threads of one process queue on a thread lock
    first, so only one of them holds the flock at a time. Creation is short, so the flock is polled often.
    An update of the custom attributes locks the json file, not the directory, and does not wait for a creation.

    :param adapter: VArray adapter; the lock is a no-op for the server adapters, the server keeps its own order
    :param varray: the VArray whose Array is created
    :param collection: collection of the VArray
    :param timeout: seconds to wait for the lock; ``Sentinel`` - ``write_lock_timeout`` of the client
    :param token: token of the write operation
    """

    POLL_INTERVAL = 0.05
    _thread_locks: dict[Path, Lock] = {}
    _thread_locks_guard = Lock()

    def __init__(
        self,
        adapter: "BaseVArrayAdapter",
        varray: "VArray",
        collection: "Collection",
        *,
        timeout: int | SentinelType,
        token: AbstractToken,
    ) -> None:
        # Circular import otherwise
        from deker_local_adapters.varray_adapter import LocalVArrayAdapter

        self.path: Path | None = None
        # the collections directory of the storage, for a missing directory of the VArray; Sentinel - no local storage
        self.collections: Path | SentinelType = Sentinel
        if isinstance(adapter, LocalVArrayAdapter):
            self.path = get_main_path(varray.id, adapter.collection_path / adapter.data_dir)
            self.collections = adapter.collection_path.parent
        self.timeout = resolve_timeout(timeout, adapter.ctx.config.write_lock_timeout)
        self.token = token
        self.flock: Flock | None = None
        self.thread_lock: Lock | None = None

    def _try_acquire(self, path: Path, collections: Path) -> bool:
        """Try to take the flock once.

        :param path: directory of the main file of the VArray
        :param collections: the collections directory of the storage
        :returns: ``True`` if the flock is held now
        :raises DekerInstanceNotExistsError: if the directory does not exist
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        flock = Flock(path)
        try:
            flock.acquire()
        except DekerLockError:
            return False
        except FileNotFoundError:
            raise_not_found(path, collections)
        self.flock = flock
        return True

    def __enter__(self) -> "ArrayCreationLock":
        """Take the thread lock, then the flock.

        :returns: the held lock
        :raises DekerLockError: if the flock is not taken within the timeout
        :raises TokenCancelledError: if the write is cancelled while it waits
        :raises DekerInstanceNotExistsError: if the directory of the VArray does not exist
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        if self.path is None or is_sentinel(self.collections):  # the server keeps its own order of creation
            return self
        with self._thread_locks_guard:
            self.thread_lock = self._thread_locks.setdefault(self.path, Lock())
        self.thread_lock.acquire()
        try:
            acquired = wait_for_unlock(
                self._try_acquire,
                (self.path, self.collections),
                timeout=self.timeout,
                interval=self.POLL_INTERVAL,
                token=self.token,
            )
        except BaseException:
            self.thread_lock.release()
            self.thread_lock = None
            raise
        if not acquired:
            self.thread_lock.release()
            self.thread_lock = None
            raise DekerLockError(f"VArray {self.path} is locked for the creation of its Arrays")
        return self

    def __exit__(self, *exc_info: Any) -> None:
        """Release the flock and the thread lock.

        :param exc_info: the exception raised in the block, if any
        """
        if self.flock is not None:
            self.flock.release()
            self.flock = None
        if self.thread_lock is not None:
            self.thread_lock.release()
            self.thread_lock = None


class UpdateMetaAttributeLock(WriteArrayLock):
    """Lock for updating the custom attributes of a ``VArray``, waited for like a write lock.

    The lock is an exclusive flock on the json file of the VArray. The update replaces the file; once the flock
    is taken, the lock makes sure it holds the file that lies at the path, so the next writer works on the file
    the holder has written. The update does not wait for the creation of the Arrays of the VArray, which holds
    the directory of the file.
    """

    ALLOWED_TYPES = ["LocalVArrayAdapter"]


class CollectionLock(BaseLock):
    """Lock for the creation of a collection: an exclusive flock on the json file of the collection.

    The lock makes the directory of the collection and its json file, empty, when they are not there. Under the lock
    the creation writes the file, unless it is written already: a written file is a collection that exists, an empty
    one is a collection not created yet. No other file is made; the deletion and the clearing take no lock.
    """

    ALLOWED_TYPES = ["LocalCollectionAdapter"]
    create_file = True

    def check_existing_lock(self, func_args: Sequence, func_kwargs: dict) -> None:  # noqa: ARG002
        """Make the directory of the collection and take the flock of its json file, waiting for its holder to leave.

        A directory taken away before its file is opened, by the deletion of the collection meanwhile, is made again.
        The retries end: the name is one directory under the collections directory (the constructor of ``Collection``
        checks it), so its file is not found only while the directory is taken away. A symlink to nothing in place of
        the directory is not taken away and no retry makes the file: the file does not exist.

        :param func_args: arguments of method call
        :param func_kwargs: keyword arguments of method call: ``timeout`` and ``token`` of the operation
        :raises DekerLockError: if the collection is not released within the timeout of the operation
        :raises DekerCriticalError: if the collections directory of the storage does not exist
        :raises FileNotFoundError: if the directory of the collection cannot be made
        :raises DekerInstanceNotExistsError: if a symlink to nothing stands in place of the directory of the collection
        """
        collections = self.instance.collections_resource
        directory = collections / self.args[1].name
        while True:
            try:
                os.mkdir(directory)  # never the collections directory: the client creates it
            except FileExistsError:
                pass
            except FileNotFoundError:
                check_storage_directory(collections)
                raise
            try:
                self._wait_and_acquire(func_kwargs, f"Collection {self.args[1].name} is locked by another creation")
                return
            except FileNotFoundError:
                check_storage_directory(collections)  # the directory is gone: made again, unless the storage is gone
                if os.path.islink(directory):
                    # a symlink to nothing, not a directory taken away: a retry would never find the file. One look
                    # at the name itself: two looks, with a deletion and another creation between them, took a plain
                    # directory that comes and goes for such a symlink
                    raise DekerInstanceNotExistsError(f"{self.get_path()} doesn't exist") from None

    def get_result(self, func: Callable, args: Any, kwargs: Any) -> Any:
        """Call the creation with the descriptor of the json file the lock holds, as its ``descriptor`` argument.

        The creation reads and writes the file through the descriptor, not the path: a deletion of the collection
        meanwhile moves the held file to the trash, and another creator may hold a new file at the path by then.

        :param func: decorated function
        :param args: Arguments of decorated function
        :param kwargs: Keyword arguments of decorated function
        :returns: result of ``func``
        :raises DekerLockError: if the lock holds nothing (a guard: the decorator takes it before the call)
        """
        if self.lock is None:  # pragma: no cover  # guard: the decorator takes the lock before the call
            raise DekerLockError(f"Collection {self.args[1].name} is not locked")
        return func(*args, **kwargs, descriptor=self.lock.descriptor)

    def get_path(self) -> Path:  # noqa: ARG002
        """Get path to the json file of the collection, in its directory."""
        collection = self.args[1]
        path = self.instance.collections_resource / collection.name / (collection.name + self.instance.file_ext)
        self.logger.debug("Got path for collection %s lock file: %s", collection.name, path)
        return path
