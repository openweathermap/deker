******
Errors
******

This page lists the exceptions DEKER raises, when it raises them, and what to do about them. All
DEKER exceptions are in ``deker.errors`` and derive from ``DekerBaseApplicationError``, so you can
catch them all with one ``except`` clause:

.. code-block:: python

   from deker.errors import DekerBaseApplicationError, DekerLockError

   try:
       ...  # work with DEKER
   except DekerLockError:
       ...  # handle one error
   except DekerBaseApplicationError:
       ...  # handle any other DEKER error

DEKER also raises some standard Python exceptions, listed at the end of the page.


DEKER exceptions
================

``DekerClientError``
   The ``Client`` cannot be created or is closed. Raised when the URI scheme is not supported by
   any installed storage package; when any other error occurs while creating the ``Client``, such
   as an invalid ``memory_limit`` (the original error is the message); and when you use a
   ``Collection``, ``Array`` or subset whose ``Client`` is closed.

   *What to do:* check the URI and installed packages (see :doc:`installation`). Objects
   obtained from a closed ``Client`` stay unusable even if it is opened again: get the collection
   and arrays again from an open ``Client``.

``DekerCollectionAlreadyExistsError``
   ``create_collection()`` or ``collection_from_dict()`` was called with the name of an existing
   collection.

   *What to do:* use ``get_collection()`` first, as in :doc:`collections`.

``DekerCollectionNotExistsError``
   A method that takes a collection name, such as ``calculate_storage_size()``, ``clear_locks()``
   or ``check_integrity()``, got a name that does not exist. Note that ``get_collection()``
   returns ``None`` instead.

``DekerValidationError``
   A value is invalid. Common causes:

   * a schema parameter is invalid, such as an unsupported ``dtype``, a scale with integer
     values, both ``labels`` and ``scale`` on one dimension, or a ``vgrid`` that does not divide
     the array shape;
   * a primary attribute is missing or has the wrong type when creating an array;
   * another array already has the same primary attribute values;
   * a custom attribute has the wrong type in ``create()`` or ``update_custom_attributes()``;
   * an ``HDF5Options`` value has the wrong format.

   The message says which value is wrong.

``DekerInvalidSchemaError``
   A schema stored in the collection metadata cannot be read, because the metadata is invalid
   or corrupted.

``DekerMetaDataError``
   The metadata of a collection or array is invalid, or ``get_collection()`` found a collection
   written by a newer version of DEKER.

   *What to do:* upgrade DEKER (see :doc:`maintaining`).

``DekerFilterError``
   ``filter()`` got all the primary attributes plus other keys: custom attributes or keys that
   are not in the schema. The message says that some arguments do not exist in the schema, even
   when the extra key is a custom attribute.

   *What to do:* pass the primary attributes only.

``DekerArrayTypeError``
   Data passed to ``update()`` does not have exactly the array's ``dtype``.

   *What to do:* convert the data, for example with ``data.astype(array.dtype)``. See
   :ref:`Writing data <writing-data>`.

``DekerArrayError``
   An array operation failed: for example ``update(None)``, or an array whose metadata is missing.

``DekerSubsetError``
   A subset operation is not possible, such as ``read_xarray()`` on a single cell.

``DekerVSubsetError``
   ``update()`` on a ``VSubset`` failed in one or more tiles. Tiles are written in parallel, so
   some tiles may already have been written when others failed: the ``VArray`` may hold a mix of
   old and new data. The ``exceptions`` attribute lists the error of each failed tile.

   *What to do:* fix the cause and write the same data again.

``DekerLockError``
   An operation met a lock held by another thread or process. Depending on the operation, it is
   raised immediately or after ``write_lock_timeout`` seconds.

   *What to do:* retry, or split the work so that writers do not touch the same arrays or tiles.
   If no other process is running, lock files may have been left by a crashed process: see
   :doc:`locks`.

``DekerMemoryError``
   A subset, a collection's arrays or an ``xarray.DataArray`` would not fit into the memory limit
   or into the available memory. Also a subclass of ``MemoryError``.

   *What to do:* select a smaller region and process the data piece by piece, or raise
   ``memory_limit`` (see :ref:`memory_limit`).

``DekerInstanceNotExistsError``
   An operation was called on an array or collection that has been deleted.

``DekerInvalidManagerCallError``
   ``collection.varrays`` was used in a collection of ``Array``.

``DekerIntegrityError``
   ``check_integrity()`` found a problem, with ``stop_on_error=True`` (the default).

``DekerExceptionGroup``
   The base of ``DekerVSubsetError``: several errors from parallel threads, listed in its
   ``exceptions`` attribute.


Local storage exceptions
========================

``deker_local_adapters.errors.DekerBrokenSymlinkError``
   An array's link points to a file that does not exist, typically because the storage was moved
   or renamed. See :ref:`Moving and copying a storage <moving-a-storage>`.

``deker_local_adapters.errors.DekerStorageError``
   A problem in the local storage layer.

For the exceptions of the server adapters, see :doc:`connecting_to_server`.


Standard exceptions
===================

``IndexError``
   A selection is invalid: a value that does not exactly match a scale, label or time; a step
   other than 1; or data passed to ``update()`` whose shape does not match the subset. See
   :doc:`reading_writing`.

``NotImplementedError``
   ``filter()`` did not get all the primary attributes: only some of them, only custom
   attributes, or only keys that are not in the schema. Filter by ID or by all primary
   attributes: see :doc:`arrays`.


Warnings
========

DEKER issues warnings of class ``deker.warnings.DekerWarning``, for example when an operation
may take a long time, such as ``calculate_storage_size()``.
