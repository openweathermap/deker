*************************
Chunking and Compression
*************************

The local storage keeps each ``Array``, and each tile of a ``VArray``, in an HDF5 file. HDF5 can
split the data inside a file into **chunks** and **compress** them. Both are set per collection,
when you create it, and apply to all its arrays. This page shows how to use them.

These options belong to ``deker-local-adapters`` and only apply to ``file://`` storage. If HDF5 is
new to you, see the `HDF5 documentation`_.

.. _HDF5 documentation: https://support.hdfgroup.org/documentation/hdf5/latest/


Setting storage options
=======================

Pass an ``HDF5Options`` object as the third argument of ``create_collection()``. The options are
stored with the collection and applied whenever data is written. Reading needs no options: each
file knows how its data is stored.

The examples on this page use this schema, the ``weather`` schema from :doc:`collections`, whose
arrays have the shape ``(24, 181, 360, 4)``:

.. code-block:: python

   from datetime import datetime, timedelta

   from deker import (
       ArraySchema,
       AttributeSchema,
       Client,
       DimensionSchema,
       HDF5CompressionOpts,
       HDF5Options,
       Scale,
       TimeDimensionSchema,
   )

   array_schema = ArraySchema(
       dimensions=[
           TimeDimensionSchema(name="day_hours", size=24, start_value="$dt", step=timedelta(hours=1)),
           DimensionSchema(name="y", size=181, scale=Scale(start_value=90.0, step=-1.0, name="lat")),
           DimensionSchema(name="x", size=360, scale=Scale(start_value=-180.0, step=1.0, name="lon")),
           DimensionSchema(
               name="weather", size=4, labels=["temperature", "humidity", "pressure", "wind_speed"]
           ),
       ],
       attributes=[AttributeSchema(name="dt", dtype=datetime, primary=True)],
       dtype=float,
   )


Chunks
======

Without chunking, the data of each file is stored as one block. With chunking, it is split into
equal pieces, which HDF5 reads, caches and compresses one by one. A read only loads the chunks it
needs, so a chunk shape that matches how you read can make reads much faster. See the
`HDF5 chunking guide`_ for details.

.. _HDF5 chunking guide: https://support.hdfgroup.org/documentation/hdf5/latest/hdf5_chunking.html

You have three choices:

* ``chunks=None``, the default: no chunking.
* ``chunks=True``: HDF5 picks a chunk shape from the array shape.
* ``chunks=(...)``: your own chunk shape, a tuple of integers with one value per dimension.

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       client.create_collection("weather_chunked_auto", array_schema, HDF5Options(chunks=True))

       client.create_collection(
           "weather_chunked_manually",
           array_schema,
           HDF5Options(chunks=(1, 181, 36, 4)),
       )

Here each manual chunk holds one hour, all latitudes, 36 longitudes and all four layers: reading
one hour of a region of up to 36 degrees of longitude loads at most two chunks.

To choose a chunk shape, start from your most frequent read pattern, and make the chunk cover it
with little extra. Chunk sizes that divide the dimension sizes evenly avoid partly filled chunks at
the edges.

For ``VArray`` collections, chunks apply inside each tile, so they should fit the tile shape.


Compression
===========

Compression makes files smaller at the cost of some CPU time when reading and writing. It works
chunk by chunk, so it needs chunking: if you set compression without chunks, chunking is switched
on with ``chunks=True``.

Wrap the compression settings in ``HDF5CompressionOpts`` and pass them to ``HDF5Options``.


Built-in filters
----------------

HDF5 has three built-in lossless filters: ``"gzip"``, ``"lzf"`` and ``"szip"``. Pass the filter
name and its options:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       compression = HDF5CompressionOpts(compression="gzip", compression_opts=9)
       client.create_collection(
           "weather_gzip",
           array_schema,
           HDF5Options(compression_opts=compression),
       )

For ``gzip``, ``compression_opts`` is the level, from ``0`` (fastest) to ``9`` (smallest).


Filters from hdf5plugin
-----------------------

The ``hdf5plugin`` package, installed with DEKER, adds many more filters, such as ``Blosc``,
``LZ4``, ``Zstd`` and ``BZip2``. Create the filter object and unpack it into
``HDF5CompressionOpts``:

.. code-block:: python

   import hdf5plugin

   with Client("file:///tmp/deker") as client:
       compression = HDF5CompressionOpts(**hdf5plugin.Zstd(clevel=6))
       client.create_collection(
           "weather_zstd",
           array_schema,
           HDF5Options(chunks=(1, 181, 36, 4), compression_opts=compression),
       )

.. attention::
   Some ``hdf5plugin`` filters, such as ``SZ``, ``SZ3``, ``Sperr`` and ``Zfp``, can be **lossy**:
   depending on their settings, they change your data to save space. Check a filter's
   documentation before using it.

See the `hdf5plugin documentation`_ for all filters and their options, and the
`h5py filter pipeline`_ for how filters are applied.

.. _hdf5plugin documentation: https://hdf5plugin.readthedocs.io/en/stable/
.. _h5py filter pipeline: https://docs.h5py.org/en/stable/high/dataset.html#filter-pipeline
