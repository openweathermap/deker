********
Glossary
********

.. glossary::
   :sorted:

   Adapter
      A package that implements storage for DEKER. Adapters are chosen by the URI scheme:
      ``deker-local-adapters`` handles ``file://`` and ``deker-server-adapters`` handles
      ``http://`` and ``https://``. Also called a plugin. See :doc:`concepts`.

   Array
      One N-dimensional array in a :term:`collection`, stored as one HDF5 file. An ``Array``
      object holds the array's metadata, not its data: index it to get a :term:`subset`, then
      read or write. See :doc:`concepts`.

   arrays_shape
      A ``VArraySchema`` parameter giving the shape of each :term:`tile`. An alternative to
      :term:`vgrid`: pass one or the other.

   Attribute
      A named, typed value attached to each array, declared in the :term:`schema`. Either a
      :term:`primary attribute` or a :term:`custom attribute`.

   Bounds
      The region of an array that a :term:`subset` covers, as a tuple of Python ``slice``
      objects in positions. Available as ``subset.bounds``.

   Chunk
      An HDF5 storage unit inside one file. Chunking and compression are set per collection with
      ``HDF5Options``. Not to be confused with a :term:`tile`, which is a separate file. See
      :doc:`chunking_compression`.

   Client
      The entry point to a storage, opened with a :term:`URI`. Creates and gets collections, and
      checks storage integrity. A collection is deleted with its own ``delete()``. Use it as a
      context manager, or call ``close()`` when done.

   Collection
      A named group of arrays that all share one :term:`schema`. Similar to a table in a
      relational database.

   Custom attribute
      An :term:`attribute` that describes an array but does not identify it. Optional at creation
      (``None`` if not given), can be changed with ``update_custom_attributes()``, and cannot be
      used for filtering.

   Dimension
      One axis of an array, with a name and a size. May carry a :term:`scale` or
      :term:`labels` for :term:`fancy indexing`. Declared with ``DimensionSchema``.

   Fancy indexing
      Selecting data by the values that describe a dimension (scale values, labels, dates and
      times) instead of by integer positions. Values must match exactly, and integers are always
      positions. See :ref:`Fancy Slicing <fancy-slicing>`.

   Fill value
      The value that marks an empty cell. Arrays are full of it until data is written, and
      ``clear()`` writes it back. Defaults to ``nan`` for floating point types, the smallest
      value for signed integers and ``0`` for unsigned integers.

   ID
      The unique identifier of an :term:`Array` or :term:`VArray`, a UUID string generated at
      creation. Find an array by ID with ``collection.filter({"id": ...})``.

   Labels
      A list of names or floats describing each position of a :term:`dimension`, such as
      ``["temperature", "humidity"]``. Lets you index that dimension by label.

   Lock
      A file lock DEKER takes to keep concurrent reads and writes safe. A conflicting
      operation raises ``DekerLockError``. See :ref:`Locks <locks>`.

   Memory limit
      The maximum amount of memory DEKER lets one operation use, set with the ``memory_limit``
      parameter of the ``Client``. Selecting a region that does not fit raises
      ``DekerMemoryError``.

   Primary attribute
      An :term:`attribute` that identifies an array, like a primary key. Required at creation,
      cannot be changed, and the combination of all primary attributes must be unique in the
      collection. Arrays are found by passing **all** primary attributes to ``filter()``.

   Scale
      A regular numeric coordinate system for a :term:`dimension`, given by a ``start_value`` and
      a ``step`` (both floats), such as latitude from ``90.0`` with step ``-1.0``. Lets you index
      that dimension by coordinate.

   Schema
      The definition shared by all arrays of a :term:`collection`: their dimensions, data type,
      fill value and attributes, plus the tile grid for :term:`VArray` collections. Cannot be
      changed after the collection is created.

   Subset
      A selected region of an :term:`Array`, created by indexing it: ``array[0, 10:20]``. The
      object that reads (``read()``, ``read_xarray()``), writes (``update()``) and clears
      (``clear()``) data. Holds no data itself.

   Tile
      One of the ordinary ``Array`` objects a :term:`VArray` is split into, each stored in its
      own file. Created the first time data is written into it.

   Time dimension
      A :term:`dimension` whose positions are dates and times, defined by a start value and a
      ``timedelta`` step. Declared with ``TimeDimensionSchema``. Can be indexed by ``datetime``,
      ISO 8601 string or ``float`` timestamp, always in UTC.

   URI
      The address of a storage given to the ``Client``. Its scheme picks the :term:`adapter`:
      ``file:///path/to/storage`` for local files, ``http(s)://host`` for a DEKER server.

   VArray
      A virtual array: one large logical array split by a regular grid into :term:`tiles <tile>`.
      Used exactly like an :term:`Array`, while DEKER reads and writes the affected tiles in
      parallel. See :doc:`concepts`.

   vgrid
      A ``VArraySchema`` parameter giving the number of :term:`tiles <tile>` along each dimension.
      An alternative to :term:`arrays_shape`: pass one or the other.

   VSubset
      A selected region of a :term:`VArray`. Works like a :term:`subset`, and splits each
      operation across the affected tiles.
