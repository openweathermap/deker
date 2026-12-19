***************************
FAQ and Troubleshooting
***************************

Answers to common questions, and fixes for common problems. For a list of all exceptions, see
:doc:`errors`.


Installation
============

``AttributeError: module 'numpy' has no attribute 'float128'`` when importing DEKER
   You are on an Apple silicon Mac. DEKER needs an x86_64 build of Python there: see
   :ref:`Apple silicon <apple-silicon>`.

Does DEKER run on Windows?
   No. DEKER relies on POSIX file locks, which Windows does not provide. Use Linux or macOS.


Designing a schema
==================

Can I change a collection's schema after creating it?
   No. Dimensions, data type, fill value and attributes are fixed when the collection is created.
   Create a new collection with the new schema and copy the data into it.

Can I store missing values as ``None``?
   No, NumPy arrays cannot hold ``None``. Empty cells hold the collection's fill value instead,
   such as ``nan`` for floats. See :doc:`arrays_and_varrays`.

Why can't labels, scale values or timestamps be integers?
   Because integers always mean positions when you select data. Use floats or strings instead:
   see :doc:`dimensions`.

Should I use ``Array`` or ``VArray``?
   Use ``VArray`` when single arrays are too large for one file or for memory, or when several
   processes must write the same array at once. Otherwise use ``Array``. See
   :doc:`arrays_and_varrays`.


Finding arrays
==============

``filter(...).first()`` returns ``None``, but the array exists
   * ``filter()`` matches exactly. Check every value, including its type.
   * Dates and times are compared as points in time, and a ``datetime`` without a time zone is
     taken as UTC. If your ``datetime`` values hold local times without a time zone, attach the
     time zone or convert them to UTC.

``NotImplementedError: Filtering by non primary attributes is not implemented yet``
   You did not pass all the primary attributes: only some of them, or only custom attributes or
   unknown keys. Pass all primary attributes, or the ID. Passing a custom attribute together with
   all the primary ones raises ``DekerFilterError`` instead. To find arrays by other criteria,
   iterate over the collection and check each array. See :doc:`arrays`.

``AttributeError: 'NoneType' object has no attribute ...``
   Usually a lookup returned ``None``: ``client.get_collection()`` for a collection that does not
   exist, or ``filter(...).first()`` for an array that does not exist. Check the result before
   using it. The same error comes from calling ``client.get_collection()`` on a closed ``Client``.


Reading and writing
===================

``IndexError`` when selecting data
   * A value does not exactly match a scale value, label or time of the dimension. There is no
     rounding to the nearest value: use ``describe()`` on a larger selection to see the valid
     values.
   * You used an integer where you meant a value: integers are always positions.
   * You used a step other than 1, such as ``array[::2]``. Read the data first, then slice the
     NumPy array.

``IndexError: Invalid data shape`` when writing
   The data must have exactly the shape of the subset. Check ``subset.shape``. Remember that a
   single position removes its dimension: ``array[0]`` has one dimension less than ``array[0:1]``.

``DekerArrayTypeError`` when writing
   The data must have exactly the array's type, and is not converted. Convert it with
   ``data.astype(array.dtype)``. Python lists only work for ``float64`` and ``int64`` arrays.

``DekerMemoryError``
   The region you selected does not fit into the memory limit or the available memory. Select a
   smaller region and process the array piece by piece. If DEKER runs in a container, set
   ``memory_limit`` to the container's limit. See :ref:`memory_limit`.

``DekerMemoryError`` when creating a collection
   One array of the schema would not fit into memory. If you never load whole arrays, pass
   ``skip_collection_create_memory_check=True`` to the ``Client``: see :doc:`client_options`.

The data is shifted by some hours
   A ``datetime`` without a time zone is taken as UTC. If your values hold local times without a
   time zone, attach the time zone or convert them to UTC before selecting.

``read_xarray()`` returns more dimensions than ``read()``
   ``read_xarray()`` keeps every dimension, and gives size ``1`` to a dimension where you selected
   a single position. See :ref:`Reading as xarray <reading-as-xarray>`.

Saving a ``read_xarray()`` result to netCDF fails
   Clear the ``attrs`` and convert time coordinates to time zone naive UTC first: see
   :ref:`Reading as xarray <reading-as-xarray>`.


Concurrency
===========

``DekerLockError``
   Another thread or process is reading or writing the same array, or the same tile of a
   ``VArray``. Retry, or split the work so that writers do not touch the same arrays or tiles: see
   :doc:`locks` and :doc:`parallel_writing`.

Writes wait for about a minute, then fail with ``DekerLockError``
   A writer waits up to ``write_lock_timeout`` seconds, 60 by default, for reads to finish. If no
   other process is running, a crashed process probably left lock files behind. Remove them with
   ``client.clear_locks()``: see :doc:`locks`.

Reads fail with ``DekerLockError``, but nothing is writing
   A process that crashed while writing a ``VArray`` probably left lock files behind. If no other
   process is using the storage, remove them with ``client.clear_locks()``: see :doc:`locks`.

Can several processes write to the same ``VArray``?
   Yes, as long as they write to different tiles. See :doc:`parallel_writing`.


Storage
=======

``DekerCollectionAlreadyExistsError`` when running a script twice
   ``create_collection()`` fails if the collection exists. Get it first, and create it only if
   ``get_collection()`` returns ``None``: see :doc:`collections`.

``DekerBrokenSymlinkError`` after moving a storage
   Finding arrays by their primary attributes only works at the path where the storage was
   created. See :ref:`Moving and copying a storage <moving-a-storage>`.

How do I back up a storage?
   Copy the storage directory to the backup location, and restore it to the **same** absolute
   path, since the storage uses absolute links internally. Make sure no process writes to the
   storage during the copy.

How much space does a storage use?
   Use ``client.calculate_storage_size()``: see :doc:`maintaining`.
