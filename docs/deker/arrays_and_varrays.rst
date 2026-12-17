****************
Array and VArray
****************

A collection holds one of two kinds of arrays: ``Array`` or ``VArray``. You choose the kind with
the schema class, ``ArraySchema`` or ``VArraySchema``, and both kinds are then used the same way.
This page explains the difference, how to choose, and the options of both schema classes.


.. _understanding-array-flavors:

Understanding the two kinds
===========================

Array
-----

An ``Array`` is stored as one HDF5 file. Each of its cells holds one value.

.. image:: images/array_0_axes.png
   :scale: 30%

.. image:: images/legend.png
   :scale: 28%
   :align: right

The illustration shows an ``Array`` of shape ``(4, 4, 4)``: ``X`` and ``Y`` form a geographic grid,
and ``Z`` holds four weather layers, as shown in the legend. Every operation on this array reads or
writes this one file.


VArray
------

A ``VArray``, or virtual array, is for data too large to handle as one file, such as a
high-resolution satellite image of the whole Earth of ``300000 x 200000`` pixels. A single file
that large is slow to handle and lets only one process write at a time.

DEKER splits a ``VArray`` by a regular grid into **tiles**. Each tile is an ordinary ``Array`` in
its own file, and DEKER joins them so that you use the ``VArray`` as one array:

.. image:: images/vgrid.png
   :scale: 35%

When you read or write a region of a ``VArray``, DEKER works out which tiles the region touches and
which part of the region belongs to each tile. For example, take a ``VArray`` of shape
``(4, 4, 4)`` split into four tiles, with position zero at the front-left-bottom corner:

.. image:: images/varray.png
   :scale: 30%

Selecting ``[1:3, :, :]`` touches all four tiles, but only the highlighted parts of them:

.. image:: images/varray_request.png
   :scale: 30%

DEKER reads or writes these parts in parallel. When reading, it combines them into one NumPy array
of the requested shape. When writing, it splits your data and writes each part to its tile.

Tiles are created on the first write into them, so a sparsely filled ``VArray`` only uses space for
the tiles that hold data.


Choosing between them
---------------------

Use ``VArray`` when:

* a single array is too large to handle comfortably as one file or to load into memory;
* several processes need to write different parts of the same array at once: locks are taken per
  tile, see :doc:`locks`;
* you usually read small regions of a large array.

Otherwise, use ``Array``: it is simpler, and has no tiling to plan.


Schema options
==============

``ArraySchema`` and ``VArraySchema`` both require:

* ``dimensions``: a list of dimension schemas, see :doc:`dimensions`;
* ``dtype``: the numeric data type of all values.

Both accept:

* ``attributes``: a list of attribute schemas, see :doc:`attributes`;
* ``fill_value``: the value that marks empty cells.

``VArraySchema`` also requires the tile grid, as ``vgrid`` or ``arrays_shape``: see
`Tile grid`_.


Data type
---------

All values of all arrays in a collection have one NumPy numeric type: an integer, unsigned
integer, floating point or complex type. Python ``int``, ``float`` and ``complex`` are converted to
``numpy.int64``, ``numpy.float64`` and ``numpy.complex128``.

The type sets the range of values you can store and the space each value takes: a
``(10, 10, 10)`` array takes about 4 KB as ``numpy.int32`` and about 8 KB as ``numpy.float64``.
See :doc:`data_types` for all supported types with their sizes and ranges.

Data you write must have exactly this type: see :ref:`Writing data <writing-data>`.


Fill value
----------

Cells that hold no data contain the fill value. Arrays are full of it until you write data, and
``clear()`` writes it back. NumPy arrays cannot hold ``None``, so the fill value has to be a value
of the array's type.

* If you do not set ``fill_value``, DEKER chooses one: ``nan`` for floating point and complex
  types, the smallest value for signed integers (such as ``-128`` for ``numpy.int8``), and ``0``
  for unsigned integers.
* If you set it, it must have the array's type.
* In both cases, it must never be a value that appears in your real data.

If every value of a type can be real data, use a larger type. For example, if all values from
``-128`` to ``127`` are valid, use ``numpy.int16`` instead of ``numpy.int8``. Or use a floating
point type, whose fill value is ``nan``. Be careful with unsigned integers, where the default
``0`` is often a valid value.


Array schema
------------

.. code-block:: python

   from deker import ArraySchema, AttributeSchema, DimensionSchema

   dimensions = [
       DimensionSchema(name="y", size=100),
       DimensionSchema(name="x", size=200),
   ]
   attributes = [
       AttributeSchema(name="name", dtype=str, primary=True),
   ]

   array_schema = ArraySchema(
       dimensions=dimensions,
       attributes=attributes,
       dtype=float,  # stored as numpy.float64; fill_value defaults to nan
   )


VArray schema
-------------

.. code-block:: python

   import numpy as np

   from deker import VArraySchema

   varray_schema = VArraySchema(
       dimensions=dimensions,
       attributes=attributes,
       dtype=np.int64,
       fill_value=-99999,
       vgrid=(2, 4),
   )


.. _varray-grid:

Tile grid
---------

A ``VArraySchema`` needs to know how to split arrays into tiles. Give **either** of:

* ``vgrid``: the number of tiles along each dimension;
* ``arrays_shape``: the shape of each tile. Added in version 1.1.0.

Both are tuples of integers, with one value per dimension, and each value must divide the size of
its dimension without remainder.

For the ``(100, 200)`` arrays above, these two schemas describe the same split into 8 tiles of
``(50, 50)``:

.. code-block:: python

   by_grid = VArraySchema(dimensions=dimensions, dtype=float, vgrid=(2, 4))
   by_shape = VArraySchema(dimensions=dimensions, dtype=float, arrays_shape=(50, 50))

   print(by_grid.arrays_shape)  # (50, 50)
   print(by_shape.vgrid)        # (2, 4)

A ``vgrid`` value of ``1`` keeps a dimension whole in every tile: ``vgrid=(1, 4)`` gives tiles of
shape ``(100, 50)``.

The collection stores the ``vgrid``, even if you gave ``arrays_shape``.

To choose a tile size, think about how you read and write:

* a region read or written at once should touch few tiles;
* processes that write in parallel should write to different tiles;
* each tile should be small enough to handle comfortably in memory.
