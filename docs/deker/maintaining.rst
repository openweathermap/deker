*********************
Maintaining a Storage
*********************

This page covers the tasks around a storage rather than its data: measuring its size, checking its
integrity, recovering from crashed processes, saving collection definitions, moving a storage and
upgrading DEKER. It applies to local storage (``file://`` URIs).


Measuring the size
==================

``calculate_storage_size()`` adds up the size of the files of the whole storage, or of one
collection:

.. code-block:: python

   from deker import Client

   with Client("file:///tmp/deker") as client:
       size = client.calculate_storage_size()
       print(size.bytes)  # the size in bytes
       print(size.human)  # the same, readable, such as 53.43 KB

To measure one collection, pass its name: ``client.calculate_storage_size("weather")``. A name that
does not exist raises ``DekerCollectionNotExistsError``.

The calculation reads the size of every file, so it can take a while on a large storage. It shows
a progress bar, and issues a ``DekerWarning`` to say so.


Checking integrity
==================

``check_integrity()`` checks that the storage is consistent, at one of four levels. Each level
includes the checks of the levels below it:

.. list-table::
   :header-rows: 1
   :widths: 10 90

   * - Level
     - Checks
   * - 1
     - Every collection can be opened from its metadata
   * - 2
     - Every array can be opened, and no lock files are left over
   * - 3
     - The paths and links of every array are valid
   * - 4
     - The data of every array can be read, by reading one point per file

Higher levels take longer: level 4 opens every data file.

.. code-block:: python

   from pathlib import Path

   with Client("file:///tmp/deker") as client:
       client.check_integrity(level=2)  # prints: Integrity check found no errors

       client.check_integrity(level=4, stop_on_error=False, to_file=Path("integrity.txt"))

The options:

* ``collection``: meant to check only the collection with this name. In DEKER 1.2 it checks that
  collection first, then all the others as well, so a problem in another collection still
  fails the check.
* ``stop_on_error``: by default, the check raises ``DekerIntegrityError`` at the first problem.
  With ``stop_on_error=False``, it goes on and prints all problems at the end.
* ``to_file``: also write the problems to a file. Pass a ``pathlib.Path``.

.. note::
   In DEKER 1.2, ``to_file=True`` or a ``str`` path writes the report, then raises
   ``AttributeError``. Pass a ``pathlib.Path`` instead.

Know the limits of the check:

* A data file or metadata file that cannot be read at all, for example because it is truncated,
  makes the check stop with the underlying error, such as ``OSError`` from h5py, instead of
  reporting it.
* An array whose data file was deleted, while its link was left behind, is not reported.


Recovering from a crashed process
=================================

A process that is killed while reading or writing can leave lock files behind, which then block
operations on the affected arrays: see :doc:`locks` for the details. ``client.clear_locks()``
removes them. Only run it when no other process is using the storage.

``check_integrity(level=2)`` reports lock files left behind by reads and by ``VArray`` writes:
it raises ``DekerIntegrityError`` with the names of the files and advises ``clear_locks()``. With
``stop_on_error=False``, however, a lock file left behind by a ``VArray`` write makes the check
stop with ``DekerLockError`` instead of reporting it (`#72`_).

.. _#72: https://github.com/openweathermap/deker/issues/72


Client properties
=================

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       print(client.is_open)       # True
       print(client.is_closed)     # False
       print(client.root_path)     # the directory holding the collections
       print(client.meta_version)  # the metadata version this DEKER version writes

``Collection`` and array objects obtained from a ``Client`` stop working when it is closed: their
operations raise ``DekerClientError``, even if the ``Client`` is opened again. Get them again from
an open ``Client``.


Saving and restoring collection definitions
===========================================

``collection.as_dict`` holds everything needed to create the collection again: its name, schema and
storage options, but not its arrays. It can be saved as JSON, and ``client.collection_from_dict()``
creates a collection from it, for example in another storage:

.. code-block:: python

   import json

   from deker import ArraySchema, DimensionSchema

   with Client("file:///tmp/deker") as client:
       collection = client.create_collection(
           "example", ArraySchema(dimensions=[DimensionSchema(name="x", size=10)], dtype=float)
       )
       definition = json.dumps(collection.as_dict)
       collection.delete()

   with Client("file:///tmp/deker-other") as client:
       collection = client.collection_from_dict(json.loads(definition))
       print(collection)  # example

``collection_from_dict()`` raises ``DekerCollectionAlreadyExistsError`` if a collection with that
name exists.


.. _moving-a-storage:

Moving and copying a storage
============================

To find an array by its primary attributes, DEKER follows a link that holds the **absolute
path** of the array's data file. This has two consequences:

* **Keep a storage where it was created.** If you move or rename its directory, ``filter()`` by
  primary attributes raises ``DekerBrokenSymlinkError``, although iterating over a collection
  still finds every array. If the storage must be reachable at another path, mount or link it at
  its original path.
* **A copy is not independent.** The links of a copied storage still point into the original, so
  finding arrays by their primary attributes in the copy fails once the original is moved or
  deleted.

To move data to a new location, create the collections there, for example from their saved
definitions, and copy the data array by array through DEKER.


Upgrading DEKER
===============

Collections carry a metadata version, which DEKER writes when it creates them. A DEKER version can
open collections with its own metadata version or an older one. ``get_collection()`` raises
``DekerMetaDataError`` for a collection written by a newer DEKER, so upgrade DEKER on all
machines that share a storage before creating collections with the new version.

See the `release notes`_ for what changed in each version.

.. _release notes: https://github.com/openweathermap/deker/releases
