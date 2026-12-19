**********
Dimensions
**********

Dimensions define the shape of the arrays in a collection: how many axes they have, how large each
axis is, and what each position along an axis means. This page covers the two kinds of dimension
and how to choose their order.

You declare dimensions in the :doc:`schema <concepts>` of a collection, as a list of
``DimensionSchema`` and ``TimeDimensionSchema`` objects. The list defines the array shape, in
order.


Defining dimensions
===================

Every dimension needs a ``name``, unique within the schema, and a ``size``, the number of
positions along it:

.. code-block:: python

   from deker import DimensionSchema

   dimensions = [
       DimensionSchema(name="height", size=255),
       DimensionSchema(name="width", size=512),
   ]

Arrays with these dimensions have the shape ``(255, 512)``.

Pass a list or a tuple of dimension schemas even if there is only one dimension:

.. code-block:: python

   dimensions = (DimensionSchema(name="total_daily_income", size=366),)

A plain dimension is indexed by integer positions only. To index it by meaningful values, give it
a scale or labels, described below. A dimension can have one or the other, not both.


Scale
-----

Use a scale when positions along a dimension map to regularly spaced numbers, such as
coordinates or heights. A scale has a ``start_value`` (the value at position ``0``) and a
``step`` (the difference between neighbouring positions), both floats, and an optional ``name``:

.. code-block:: python

   from deker import DimensionSchema, Scale

   dimensions = [
       DimensionSchema(
           name="height",
           size=255,
           scale=Scale(start_value=0.0, step=0.25, name="meters"),
       ),
       DimensionSchema(
           name="width",
           size=512,
           scale={"start_value": 1.0, "step": 0.5},  # a dict works too
       ),
   ]

Here position ``1`` of ``height`` is ``0.25`` meters and the last position, ``254``, is ``63.5``
meters.

.. note::
   Selecting by a scale value works reliably only when the step is exact in binary floating point,
   such as ``0.5``, ``0.25`` or ``0.125``. With a step such as ``0.1`` or ``0.01``, most values on
   the scale cannot be selected and raise ``IndexError``. Select by position in that case.

Both values can be negative. For example, the ERA5 weather model uses a global grid of
``721 x 1440`` cells, ``0.25`` degrees apart, starting in the north-west corner at latitude
``90.0`` and longitude ``-180.0``:

.. code-block:: python

   dimensions = [
       DimensionSchema(name="y", size=721, scale=Scale(start_value=90.0, step=-0.25, name="lat")),
       DimensionSchema(name="x", size=1440, scale=Scale(start_value=-180.0, step=0.25, name="lon")),
   ]

With this scale, position ``(0, 0)`` is at latitude ``90.0``, longitude ``-180.0``; position
``(360, 720)`` is at ``0.0, 0.0``; and the last position, ``(720, 1439)``, is at ``-90.0,
179.75``. You can select data with these coordinates instead of computing positions yourself:
see :doc:`reading_writing`.


Labels
------

Use labels when positions have names rather than a regular scale. Labels are a list or tuple of
unique strings, one per position:

.. code-block:: python

   dimensions = [
       DimensionSchema(
           name="weather_layers",
           size=4,
           labels=["temperature", "pressure", "wind_speed", "humidity"],
       ),
   ]

Position ``0`` is ``"temperature"`` and position ``2`` is ``"wind_speed"``, and you can select a
layer by its label.

Labels are stored in full in the collection metadata, while a scale is computed from its start
value and step. Prefer a scale for long, regularly spaced dimensions.


Why scale values and labels cannot be integers
----------------------------------------------

When you index an array, an integer always means a position, as in NumPy. A float, string or
date means a value on the dimension's scale, labels or time axis. So values must never be
integers:

* define scale ``start_value`` and ``step`` as floats, such as ``1.0`` instead of ``1``;
* use strings as labels: numbers can be given as labels, but you cannot select by them;
* pass timestamps as floats, not integers.


Time dimensions
===============

Use ``TimeDimensionSchema`` for an axis of regularly spaced dates and times. Besides ``name`` and
``size``, it has a ``start_value`` and a ``step``, which must be a ``datetime.timedelta``:

.. code-block:: python

   from datetime import datetime, timedelta, timezone

   from deker import TimeDimensionSchema

   dimensions = [
       TimeDimensionSchema(
           name="dt",
           size=8760,
           start_value=datetime(2023, 1, 1, tzinfo=timezone.utc),
           step=timedelta(hours=1),
       ),
   ]

This dimension covers every hour of 2023, from ``2023-01-01 00:00`` to ``2023-12-31 23:00``. You
can index it by ``datetime``, by ISO 8601 string or by ``float`` timestamp. The step can be
anything from microseconds to weeks.


Fixed or per-array start
------------------------

A ``datetime`` as ``start_value`` gives **all** arrays of the collection the same time axis. More
often, each array covers its own period, such as one forecast run or one day. Then set
``start_value`` to the name of a ``datetime`` attribute, prefixed with ``$``:

.. code-block:: python

   from deker import AttributeSchema

   dimensions = [
       TimeDimensionSchema(
           name="dt",
           size=24,
           start_value="$forecast_start",
           step=timedelta(hours=1),
       ),
   ]
   attributes = [
       AttributeSchema(name="forecast_start", dtype=datetime, primary=True),
   ]

Each array then takes its start time from its own ``forecast_start`` attribute. The attribute can
be primary or custom, and its value is required when you create an array. See
:doc:`attributes`.


Time zones
----------

DEKER stores all dates and times in UTC. A ``datetime`` with a time zone is converted to UTC, and
a ``datetime`` without one is taken as UTC, not as your local time. Convert local times to UTC
before you create arrays or index by time, for example with ``get_utc()`` from
``deker_tools.time``.


.. _dimension-order:

Choosing the dimension order
============================

The order of the dimensions does not change what you can store, but it changes how fast you can
read it. Inside each HDF5 file, cells that are next to each other along the **last** dimension are
stored next to each other on disk, as in a NumPy array. Reading a region that is contiguous on disk
is faster than collecting cells from far apart.

So order the dimensions by how you read the data:

* put **last** the dimensions you usually read in full;
* put **first** the dimensions you usually pick a single position from.

For example, consider weather data with a time axis, a geographic grid and four weather layers:

* if you usually read **all layers for one point** (a forecast for one place), use
  ``(time, lat, lon, layer)``: the four values you need are stored together;
* if you usually read **one layer for a whole region** (a temperature map), use
  ``(time, layer, lat, lon)``: the map is stored as one contiguous block.

Decide the order before creating the collection: it cannot be changed later. HDF5 chunking also
affects the layout inside a file and can be tuned for your read pattern: see
:doc:`chunking_compression`.


Dimensions of an existing array
===============================

Each array turns the dimension schemas into ``Dimension`` and ``TimeDimension`` objects, available
as ``array.dimensions``. They have the ``name`` and ``size`` of the dimension, and its ``scale``
and ``labels``, or for a time dimension its actual ``start_value`` and ``step``. For a
per-array start, ``start_value`` is the start time of this particular array.
