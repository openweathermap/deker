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

from collections.abc import Callable
from functools import wraps
from typing import TYPE_CHECKING, Any, Concatenate, NoReturn, ParamSpec, TypeVar

from deker.errors import DekerAdapterClosedError, DekerCollectionNotExistsError, DekerInstanceNotExistsError

if TYPE_CHECKING:
    from deker.ABC.base_subset import BaseSubset
    from deker.collection import Collection

P = ParamSpec("P")
R = TypeVar("R")
# text of the error of an object that does not exist anymore, with the name of the method it was asked for
_NOT_EXISTING = "{instance} doesn't exist, create new or get an instance again to be able to call {method}"
# text of the error of an object whose collection does not exist anymore, with the name of the collection
_COLLECTION_NOT_EXISTING = "Collection {name} does not exist at this storage"
# the errors of what does not exist: the object asked for, or its collection
NOT_EXISTING_ERRORS = (DekerInstanceNotExistsError, DekerCollectionNotExistsError)


def raise_not_existing(message: str, collection: str, *, collection_deleted: bool) -> NoReturn:
    """Raise the error of an object that does not exist: the error of its collection, if the collection is deleted.

    The one place that decides between the two errors. It is called only on the way of an error, once the object is
    found missing, so whether the collection exists is looked at only then. The error does not chain the one being
    handled.

    :param message: the text of the error of the object, for a collection that exists
    :param collection: name of the collection of the object
    :param collection_deleted: the collection does not exist anymore
    :raises DekerCollectionNotExistsError: if the collection is deleted
    :raises DekerInstanceNotExistsError: if the collection exists
    """
    if collection_deleted:
        raise DekerCollectionNotExistsError(_COLLECTION_NOT_EXISTING.format(name=collection)) from None
    raise DekerInstanceNotExistsError(message) from None


def raise_deleted(instance: "Collection | BaseSubset[Any]", method: str) -> NoReturn:
    """Raise the error of an object found deleted when one of its methods is called.

    Its collection is asked whether it exists only now, on the way of the error.

    :param instance: the collection, or the subset of an array, found deleted
    :param method: qualified name of the method called
    :raises DekerCollectionNotExistsError: if the collection of the object is deleted
    :raises DekerInstanceNotExistsError: if the collection exists
    """
    collection = instance._collection
    message = _NOT_EXISTING.format(instance=instance, method=method)
    raise_not_existing(message, collection.name, collection_deleted=collection._is_deleted())


def check_ctx_state(method: Callable[Concatenate[Any, P], R]) -> Callable[Concatenate[Any, P], R]:
    """Reject the calls of an adapter method after the client context was closed.

    The decorated method keeps its signature for type checkers.

    :param method: adapter method
    :returns: the decorated method, raising ``DekerAdapterClosedError`` on a closed context
    """

    @wraps(method)
    def ctx_checker(self: Any, *args: P.args, **kwargs: P.kwargs) -> R:
        """Inner executor methods wrapper.

        :param self: Adapter instance
        :param args: any
        :param kwargs: any
        :returns: result of the method
        """
        if self.ctx.is_closed:
            raise DekerAdapterClosedError(f"{self.__class__.__name__} is closed")
        return method(self, *args, **kwargs)

    return ctx_checker


def not_deleted(method: Callable[Concatenate[Any, P], R]) -> Callable[Concatenate[Any, P], R]:
    """Set rules of invocation for objects that could be deleted.

    If the object was deleted, do not call func: raise the error of the object, or of its collection if the collection
    is deleted (``raise_deleted``). The decorated method keeps its signature for type checkers.

    :param method: method to decorate
    :returns: the decorated method
    """

    @wraps(method)
    def _inner(self: Any, *args: P.args, **kwargs: P.kwargs) -> R:
        """Check instance for flag.

        :param self: class instance
        :param args: any
        :param kwargs: any
        :returns: result of the method
        """
        if self._is_deleted():
            raise_deleted(self, method.__qualname__)
        return method(self, *args, **kwargs)

    return _inner
