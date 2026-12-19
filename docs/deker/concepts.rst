*************
Core Concepts
*************

This page explains the model behind DEKER: the objects you work with, how they relate, and the
rules they follow. Read it after the :doc:`quickstart`, or before it if you prefer to understand
first and code second. The other chapters go into the details of each part.


The big picture
===============

Everything in DEKER is reached through a chain of five objects. Each one narrows down what you are
looking at, and only the last step touches your data:

.. code-block:: text

   Client("file:///tmp/deker")              a connection to one storage
     └── Collection "weather"               a named group of arrays sharing one schema
           └── Array or VArray              one N-dimensional array, found by its attributes
                 └── Subset  array[...]     a selected region of that array
                       └── read()           numpy.ndarray: the data is read here

* A :term:`Client` opens a storage given by a :term:`URI` and manages its collections.
* A :term:`Collection` holds arrays that all have the same :term:`schema`: same dimensions, same
  data type, same attributes.
* An :term:`Array` (or a :term:`VArray`, see below) is one N-dimensional array in the collection.
  It knows its shape, its dimensions and its attributes, but does not load its data.
* A :term:`Subset` is what you get by indexing an array, as in ``array[0, 10:20]``. It knows
  which region you selected, and it is the object that reads, writes and clears data.


DEKER compared to what you know
===============================

If you know relational databases or NumPy, these analogies help:

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - DEKER
     - Relational database
     - NumPy / xarray
   * - Storage (URI)
     - Database
     - A directory of files
   * - Collection
     - Table
     - --
   * - Schema
     - Table definition
     - Shape, dtype and coordinates
   * - Array / VArray
     - A row, whose value is a whole N-dimensional array
     - ``numpy.ndarray`` / ``xarray.DataArray``
   * - Primary attributes
     - Primary key
     - --
   * - Custom attributes
     - Other columns
     - ``DataArray.attrs``
   * - Subset
     - --
     - A slice, but nothing is read until you call ``read()``

The analogy has limits: there is no query language, and you find arrays only by exact match of
their primary attributes or ID (see `Identity and attributes`_).


Schemas
=======

A collection's schema has three parts:

* **Dimensions**: the name and size of each axis, in order. A dimension can also carry a
  :term:`scale` (regular numeric coordinates, such as latitude) or :term:`labels` (names, such as
  ``"temperature"``). A :term:`time dimension` maps positions to dates and times.
* **Data type and fill value**: one NumPy numeric type for all values of all arrays, and the
  value that marks an empty cell (see `Empty cells and fill values`_).
* **Attributes**: the metadata each array carries (see `Identity and attributes`_).

**A schema is immutable.** Once the collection exists, you cannot add, remove or resize
dimensions, or change attributes or the data type. To change the structure, create a new
collection and copy the data. This is why it pays to design the schema with your queries in mind:
see `Dimension order`_.

You define a schema with *schema* classes (``DimensionSchema``, ``TimeDimensionSchema``,
``AttributeSchema``, ``ArraySchema``, ``VArraySchema``). Each array then gets *instance* objects
built from them: ``array.dimensions`` returns ``Dimension`` and ``TimeDimension`` objects, which
know their actual values, for example the real start time of this particular array.

All details: :doc:`dimensions`, :doc:`attributes` and :doc:`arrays_and_varrays`.


Array and VArray
================

A collection holds one of two kinds of arrays, chosen by its schema: ``ArraySchema`` makes a
collection of ``Array``, ``VArraySchema`` makes a collection of ``VArray``.

**Array** is stored as one HDF5 file. It is the simple choice when each array fits comfortably in
one file and in memory.

**VArray**, a "virtual array", is one large logical array split by a regular grid into
:term:`tiles <tile>`, where each tile is an ordinary ``Array`` in its own file. You never handle
the tiles yourself: you read and write a ``VArray`` exactly like an ``Array``, and DEKER works out
which tiles each operation touches, then processes them in parallel.

.. image:: images/vgrid.png
   :scale: 35%

Choose ``VArray`` when:

* a single array is too large to handle comfortably as one file or to load in memory, such as a
  global high-resolution satellite image;
* several processes need to write different parts of the same array at the same time, since
  locks are taken per tile (see `Concurrency`_);
* you usually read small regions of a large array.

You define the split with **either** :term:`vgrid` (how many tiles along each dimension)
**or** :term:`arrays_shape` (the shape of each tile). Both must divide the array shape without
remainder. For an array of shape ``(100, 200)``, ``vgrid=(2, 4)`` and ``arrays_shape=(50, 50)``
describe the same split.

Tiles are created **lazily**: a new ``VArray`` has no tile files, and a tile file appears the first
time you write data into it. A sparsely filled ``VArray`` uses space only for the tiles you wrote.

All details: :ref:`Understanding Array Flavors <understanding-array-flavors>` and
:ref:`VArray Grid <varray-grid>`.


Identity and attributes
=======================

Every array has a unique :term:`ID` (a UUID string), generated at creation. Beyond that, arrays
are described by two kinds of attributes, both declared in the schema:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * -
     - Primary attributes
     - Custom attributes
   * - Purpose
     - Identify the array
     - Describe the array
   * - Required at creation
     - Yes, all of them
     - No, missing values are ``None`` [#]_
   * - Can be changed later
     - No
     - Yes, with ``update_custom_attributes()``
   * - Can be used to find the array
     - Yes, with **all** primary attributes at once
     - No
   * - Must be unique
     - Yes, as a combination
     - No

.. [#] Except a ``datetime`` custom attribute that a time dimension uses as its start value
   (see :doc:`attributes`).

You find an array in a collection in one of two ways:

.. code-block:: python

   collection.filter({"id": "9d7b32ee-d51e-5a0b-b2d9-9a654cb1991d"}).first()
   collection.filter({"date": datetime(2024, 1, 1)}).first()  # all primary attributes

Filtering is an exact match. There are no ranges, partial matches or conditions, and filtering by
custom attributes raises ``NotImplementedError``. ``first()`` returns ``None`` when nothing
matches. Without primary attributes, the only ways to reach an array are its ID or iterating
over the whole collection, so define at least one primary attribute in every schema.


What touches the storage
========================

Most DEKER objects are lazy handles. This table shows which operations actually read or write
the storage:

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Operation
     - What it does in the storage
   * - ``Client(uri)``
     - Opens the storage, and creates its directory if needed
   * - ``client.create_collection(...)``
     - Writes the collection metadata
   * - ``collection.create(...)``
     - ``Array``: creates its file, with metadata only. ``VArray``: writes its metadata only
   * - ``collection.filter(...)``
     - Nothing, until ``first()`` or ``last()`` reads the matching array's metadata
   * - ``array[...]``
     - Nothing: computes the selected region and checks the `memory limit <Memory guard_>`_
   * - ``subset.describe()``
     - Nothing: computed from the schema
   * - ``subset.read()``, ``subset.read_xarray()``
     - **Reads data**
   * - ``subset.update(data)``, ``subset.clear()``
     - **Writes data**
   * - ``array.update_custom_attributes(...)``
     - Writes metadata

``read()`` returns a ``numpy.ndarray``, or a NumPy scalar if you selected a single cell.


Indexing
========

You select a region of an array with square brackets, as in NumPy. DEKER also lets you use the
values that describe a dimension instead of positions: this is :term:`fancy indexing`. The rules
are:

* **An integer is always a position**, as in NumPy: ``array[0]`` is the first element along the
  first dimension, ``array[-1]`` the last.
* **Any other type is a value**: a ``float`` is looked up in the dimension's scale, a ``str`` in
  its labels, and a ``datetime``, ISO 8601 string or ``float`` timestamp in its time dimension.
  This is why scale values, labels and timestamps can never be integers.
* **Values must match exactly.** A value that is not on the scale, labels or time grid raises
  ``IndexError``. There is no nearest-neighbour lookup.
* **The stop of a slice is excluded**, as in Python: with labels
  ``["temperature", "humidity", "pressure", "wind_speed"]`` on the last of four dimensions,
  ``array[:, :, :, :"pressure"]`` selects ``temperature`` and ``humidity`` only.
* **An ellipsis stands for one dimension only.** In NumPy, ``...`` stands for all the dimensions
  you leave out; in DEKER, for one. On an array of four dimensions, ``array[..., 0]`` indexes the
  second dimension, not the last. Write out every dimension before the one you index instead:
  ``array[:, :, :, 0]``.
* **The step must be 1.** ``array[::2]`` raises ``IndexError``. Read the data, then slice the
  resulting NumPy array with a step.
* **An integer or a single value removes that dimension** from the result, as in NumPy. A slice
  keeps it.

For example, for an array with dimensions ``(hour, lat, lon)`` where ``lat`` has scale ``90.0``
to ``-90.0`` with step ``-1.0``:

.. code-block:: python

   array[12, 51.0, 0.0]            # one cell: shape ()
   array[12, 60.0:50.0, -10.0:2.0] # shape (10, 12): latitudes 60 to 51, longitudes -10 to 1
   array[:, 51.0]                  # shape (24, 360)

``subset.describe()`` shows which scale values, labels or times a subset covers, which is a
good way to check a selection before reading or writing.

All details: :ref:`Fancy Slicing <fancy-slicing>`.


.. _concepts-dimension-order:

Dimension order
===============

The order of dimensions affects how fast you can read data. In the underlying HDF5 files, values
are stored so that cells next to each other along the **last** dimension are next to each other
on disk, as in a NumPy array. Reading a region that is contiguous on disk is faster than gathering
cells from far apart.

So put last the dimensions you usually read together, and put first the ones you usually pick a
single value from. For example, if you usually read all weather layers for one point, order the
dimensions as ``(time, lat, lon, layer)``. If you usually read a whole map of one layer, order
them as ``(time, layer, lat, lon)``.

:doc:`HDF5 chunking <chunking_compression>` changes how data is laid out inside a file, and can be
tuned for your read pattern as well. More examples: :ref:`Choosing the dimension order
<dimension-order>`.


Empty cells and fill values
===========================

NumPy arrays cannot hold ``None``, so DEKER marks empty cells with a :term:`fill value`. Until you
write data, every cell of an array holds the fill value, and ``clear()`` writes the fill value
back.

If you do not set it in the schema, the fill value depends on the data type:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Data type
     - Default fill value
   * - Floating point and complex
     - ``nan``
   * - Signed integer
     - The smallest value, such as ``-128`` for ``int8``
   * - Unsigned integer
     - ``0``

The fill value must never be a value that appears in your real data. This matters most for
unsigned integers, where the default ``0`` is often a valid value: set your own ``fill_value``,
or choose a larger or floating point type.


Time and time zones
===================

DEKER stores all dates and times in **UTC**. A ``datetime`` with a time zone is converted to UTC.
A ``datetime`` without a time zone is taken **as UTC**, not as your local time. Convert local times
to UTC before you create arrays, filter or index by time, or you will get the wrong data or no
match at all.

A time dimension has a fixed ``step`` and either a fixed ``start_value`` shared by all arrays, or a
reference to a ``datetime`` attribute, written as ``start_value="$attribute_name"``, so that each
array starts at its own time.


Memory guard
============

DEKER is designed for arrays larger than memory, so it checks memory **before** it loads data,
instead of letting the process run out of memory. When you create a subset (``array[...]``), it
compares the size of the selected region with the free memory and with the ``memory_limit`` you
can set on the ``Client``, and raises ``DekerMemoryError`` if the region does not fit. The same
check runs when you create a collection and when you call ``read_xarray()``.

If you hit this error, select a smaller region and process the array piece by piece.

All details: :ref:`memory_limit <memory_limit>`.


Concurrency
===========

DEKER is safe to use from several processes at once. It uses file locks:

* Many readers can read the same array at the same time.
* Writing an array is exclusive: a write fails with ``DekerLockError`` if the array is being
  written, and waits for a while if it is being read.
* For a ``VArray``, locks are taken per tile, so processes can write different regions of the same
  ``VArray`` in parallel, as long as the regions do not touch the same tiles.
* Threads of one process are not protected from a ``VArray`` write of that same process: while it
  runs, other threads can read and update the tiles it is writing.

All details: :ref:`Locks <locks>`.


Where data lives
================

DEKER itself contains no storage code. Storage backends are separate packages, chosen by the
scheme of the URI you give to the ``Client``:

* ``file://`` uses ``deker-local-adapters``, which is always installed: HDF5 files on a local
  file system. Network file systems, such as NFS, are not supported: the locks rely on ``flock``,
  which does not work there.
* ``http://`` and ``https://`` use ``deker-server-adapters``, an optional package, to talk to a
  DEKER server (see :doc:`connecting_to_server`).

Your code is the same for both, apart from the URI.

With ``file://``, the storage is a directory tree. You should not need to touch it, but it helps
to know what is there:

.. code-block:: text

   /tmp/deker/
   └── collections/
       ├── weather.lock
       └── weather/
           ├── weather.json          collection metadata, including the schema
           ├── array_data/           one HDF5 file per Array, with its data and metadata
           ├── array_symlinks/       links named by primary attribute values, used by filter()
           ├── varray_data/          one JSON file per VArray (VArray collections only)
           └── varray_symlinks/      links named by primary attribute values (VArray collections only)

In a ``VArray`` collection, the tiles are the files in ``array_data``.
