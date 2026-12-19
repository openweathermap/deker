************************
Reading and Writing Data
************************

You read and write data through **subsets**: index an array with square brackets to select a
region, then call ``read()``, ``update()`` or ``clear()`` on the result. This page covers selecting
regions, including by coordinates, labels and dates, and the rules for each operation.

The examples use the ``weather`` collection defined in :doc:`collections`. To run them on their
own, run this setup first:

.. code-block:: python

   from datetime import datetime, timedelta

   import numpy as np

   from deker import (
       ArraySchema,
       AttributeSchema,
       Client,
       DimensionSchema,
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
       attributes=[
           AttributeSchema(name="dt", dtype=datetime, primary=True),
           AttributeSchema(name="tm", dtype=int, primary=False),
       ],
       dtype=float,
   )

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       if collection is None:
           collection = client.create_collection("weather", array_schema)
       if collection.filter({"dt": datetime(2023, 1, 1)}).first() is None:
           collection.create({"dt": datetime(2023, 1, 1)})

All dates and times on this page are in UTC.


Subsets
=======

Indexing an ``Array`` gives a ``Subset``, and indexing a ``VArray`` gives a ``VSubset``. Both work
the same way:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       array = collection.filter({"dt": datetime(2023, 1, 1)}).first()

       subset = array[0, 0:10]
       print(subset.shape)       # (10, 360, 4)
       print(subset.bounds)      # (0, slice(0, 10, None))
       print(subset.dtype)       # <class 'numpy.float64'>
       print(subset.fill_value)  # nan

A subset holds no data and does not access the storage until you call one of its methods. To work
with a whole array, use ``array[:]`` or ``array[...]``.

When you create a subset, DEKER checks that the selected region fits into memory, and raises
``DekerMemoryError`` if it does not. Select a smaller region, or raise the limit: see
:ref:`memory_limit`.


.. _fancy-slicing:

Selecting data
==============

By position
-----------

Integers select positions, exactly as in NumPy: ``array[0]`` is the first position along the first
dimension, ``array[-1]`` the last, and ``array[2:5]`` positions ``2``, ``3`` and ``4``. If NumPy
indexing is new to you, see the `NumPy indexing guide`_.

.. _NumPy indexing guide: https://numpy.org/doc/stable/user/basics.indexing.html


By value
--------

If a dimension has a scale, labels or a time axis, you can also select by value:

* a ``float`` selects a position on a dimension's scale;
* a ``str`` selects a label;
* a ``datetime``, an ISO 8601 string or a ``float`` timestamp selects a position on a time
  dimension.

The ``weather`` arrays have dimensions ``day_hours`` (from the ``dt`` attribute, hourly), ``y``
(latitude from ``90.0`` to ``-90.0``), ``x`` (longitude from ``-180.0`` to ``179.0``) and
``weather`` (four labelled layers). These two subsets are the same:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       by_value = array[
           datetime(2023, 1, 1, 5):datetime(2023, 1, 1, 10),  # 05:00 to 09:00
           -44.0:-45.0,                                        # latitude -44
           -1.0:1.0,                                           # longitudes -1 and 0
           :"pressure",                                        # temperature and humidity
       ]
       by_position = array[5:10, 134:135, 179:181, :2]

       print(by_value.describe() == by_position.describe())  # True: same cells
       print(by_value.shape)                                 # (5, 1, 2, 2)


Selection rules
---------------

* **An integer is always a position.** This is why scale values, labels and timestamps must not be
  integers: see :doc:`dimensions`.
* **Values must match exactly.** A value that is not on the dimension's scale, labels or time axis
  raises ``IndexError``. There is no rounding to the nearest value.
* **The stop of a slice is excluded**, as in Python: ``:"pressure"`` selects the layers before
  ``"pressure"``, and ``datetime(2023, 1, 1, 5):datetime(2023, 1, 1, 10)`` ends at ``09:00``.
* **The step must be 1.** ``array[::2]`` raises ``IndexError``. To take every other value, read
  the data first, then slice the NumPy array.
* **A single position or value removes its dimension** from the result, as in NumPy. A slice keeps
  it: ``array[0].shape`` is ``(181, 360, 4)``, ``array[0:1].shape`` is ``(1, 181, 360, 4)``.

Like the rest of DEKER, time selection works in UTC, and a ``datetime`` without a time zone is
taken as UTC.


Checking a selection
--------------------

``describe()`` shows the values a subset covers along each dimension: scale values, labels and
times where the dimension has them, positions otherwise. It is a good way to check a selection
before reading or writing:

.. code-block:: python

   from pprint import pprint

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       subset = array[datetime(2023, 1, 1, 5):datetime(2023, 1, 1, 8), -44.0, -1.0:1.0]
       pprint(subset.describe())

   # OrderedDict([('day_hours',
   #               [datetime.datetime(2023, 1, 1, 5, 0, tzinfo=datetime.timezone.utc),
   #                datetime.datetime(2023, 1, 1, 6, 0, tzinfo=datetime.timezone.utc),
   #                datetime.datetime(2023, 1, 1, 7, 0, tzinfo=datetime.timezone.utc)]),
   #              ('y', [-44.0]),
   #              ('x', [-1.0, 0.0]),
   #              ('weather',
   #               ['temperature', 'humidity', 'pressure', 'wind_speed'])])

The description lists every value of the subset, so for large subsets it can use a lot of memory.


Reading data
============

``read()`` returns the data of a subset as a ``numpy.ndarray`` of the subset's shape and type, or
as a NumPy scalar if you selected a single cell. Cells without data hold the fill value:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       print(array[0, 0, 0].read())     # [nan nan nan nan]: no data written yet
       print(array[0, 0, 0, 0].read())  # nan

For a ``VSubset``, DEKER reads the affected parts of all tiles in parallel and combines them into
one array.


.. _writing-data:

Writing data
============

``update()`` writes data into a subset. It inserts new values and replaces existing ones:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       array[:].update(np.random.random(array.shape))

       subset = array[0, 0, 0]
       subset.update(np.array([0.1, 0.2, 0.3, 0.4]))
       print(subset.read())  # [0.1 0.2 0.3 0.4]

The data must match the subset in two ways:

* **Shape.** The data must have exactly the shape of the subset. You cannot write 10 values into 9
  cells, or into 11. A mismatch raises ``IndexError``.
* **Type.** A NumPy array or a list must have exactly the array's type. DEKER does not convert
  it: writing ``float64`` data into a ``float32`` array, or integers into a ``float64`` array,
  raises ``DekerArrayTypeError``. Convert first, for example with ``data.astype(array.dtype)``.
  A single number is converted if its value does not change: ``update(1)`` into a ``float64``
  array works, ``update(0.1)`` into a ``float32`` array raises ``DekerArrayTypeError``.

Python lists are converted to NumPy arrays first, with NumPy's default types: a list of floats
becomes ``float64`` and a list of integers becomes ``int64``. So lists work for ``float64`` and
``int64`` arrays only:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       array[0, 0, 0].update([1.0, 2.0, 3.0, 4.0])  # works: the array is float64

When you write into an array that has no data yet, DEKER fills the rest of it with the fill value.
For a ``VArray``, it only creates the tiles your data touches.


Clearing data
=============

``clear()`` resets the cells of a subset to the fill value:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       array[0, 0, 0].clear()
       print(array[0, 0, 0].read())  # [nan nan nan nan]

       array[:].clear()  # the whole array is empty again

When an ``Array`` holds only the fill value, its data is removed from the file. The file itself
stays, with the array's metadata, so the array still exists and can be written again. To remove the
array, use ``array.delete()``: see :doc:`arrays`.


.. _reading-as-xarray:

Reading as xarray
=================

``read_xarray()`` reads a subset into an ``xarray.DataArray``, with the dimension names, and the
scale values, labels and times as coordinates. From there you can convert the data to ``pandas``,
netCDF, Zarr and other formats.

It needs the ``xarray`` package, which is not installed by default: install it with
``pip install deker[xarray]`` (see :doc:`installation`).

.. code-block:: python

   import xarray

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       data_array: xarray.DataArray = array[0, 0:3, 0:3].read_xarray()

       print(data_array.dims)   # ('day_hours', 'y', 'x', 'weather')
       print(data_array.shape)  # (1, 3, 3, 4)
       print(data_array.attrs)  # the array's primary and custom attributes
       print(type(data_array.to_dataframe()))  # <class 'pandas.DataFrame'>

Unlike ``read()``, ``read_xarray()`` keeps every dimension: a dimension where you selected a single
position, such as ``day_hours`` above, has size ``1``.

To save the result as netCDF or Zarr, two things need converting first, because these formats
cannot store them:

* ``attrs`` holds the array's primary and custom attributes as dictionaries: clear or flatten it;
* time coordinates are time zone aware ``datetime`` objects: convert them to time zone naive UTC
  timestamps.

.. code-block:: python

   import pandas as pd

   data_array.attrs = {}
   utc_times = pd.to_datetime(list(data_array["day_hours"].values), utc=True).tz_localize(None)
   data_array = data_array.assign_coords(day_hours=utc_times)

   data_array.to_netcdf("/tmp/subset.nc")  # needs the netCDF4 or scipy package

A subset of a single cell cannot be converted: ``read_xarray()`` raises ``DekerSubsetError``. Like
subset creation, ``read_xarray()`` checks the memory limit before reading. See the
`xarray.DataArray documentation`_ for everything you can do with the result.

.. _xarray.DataArray documentation: https://docs.xarray.dev/en/stable/generated/xarray.DataArray.html
