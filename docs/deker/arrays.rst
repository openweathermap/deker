***************************
Creating and Finding Arrays
***************************

This page shows how to create arrays in a collection, find them again, and manage their
attributes. To read and write their data, see :doc:`reading_writing`.

The examples use the ``weather`` collection defined in :doc:`collections`. To run them on their
own, run this setup first:

.. code-block:: python

   from datetime import datetime, timedelta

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
       if client.get_collection("weather") is None:
           client.create_collection("weather", array_schema)

All dates and times on this page are in UTC.


Creating an array
=================

Create an array with ``collection.create()``, passing the values of its primary attributes:

.. code-block:: python

   from deker import Client

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       array = collection.create({"dt": datetime(2023, 1, 1)})

       print(array.id)                  # a UUID, such as 9d7b32ee-d51e-5a0b-b2d9-9a654cb1991d
       print(array.primary_attributes["dt"])  # 2023-01-01 00:00:00+00:00
       print(array.custom_attributes["tm"])   # None

The ``weather`` schema takes the start of the ``day_hours`` time dimension from the ``dt``
attribute, so this array covers the 24 hours of 1 January 2023.

``create()`` takes two dictionaries:

#. the primary attributes, required: all of them must be given;
#. the custom attributes, optional: missing ones are set to ``None``.

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       collection.create({"dt": datetime(2023, 1, 2)}, {"tm": 1672617600})

If the schema has no attributes, call ``collection.create()`` without arguments.

Each array gets a unique ID, a UUID string, when it is created. Creating a second array with the
same primary attribute values raises ``DekerValidationError``.


What creation does in the storage
---------------------------------

Creating an ``Array`` creates its HDF5 file right away, holding only the array's metadata. The data
is added when you first write it; until then, reading returns the fill value everywhere.

Creating a ``VArray`` stores only its metadata. Its tiles are created when you first write data
into them.

So you can create arrays ahead of time and fill them later. For example, to prepare one array for
each remaining day of January 2023:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")

       for day in range(3, 32):
           collection.create({"dt": datetime(2023, 1, day)})


Listing arrays
==============

A collection is iterable, and yields all its arrays, in no particular order:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")

       for array in collection:
           print(array.primary_attributes["dt"])


Finding arrays
==============

To get one array, filter the collection by its ID or by **all** its primary attributes, then call
``first()``:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")

       by_attributes = collection.filter({"dt": datetime(2023, 1, 1)}).first()
       by_id = collection.filter({"id": by_attributes.id}).first()

       print(by_attributes.id == by_id.id)  # True

Attributes of type ``datetime`` can also be given as ISO 8601 strings:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       array = collection.filter({"dt": "2023-01-15T00:00:00"}).first()

The rules:

* ``filter()`` matches exactly. There are no ranges, partial matches or conditions.
* You must pass **all** primary attributes and nothing else, or the ID. Without all the primary
  attributes, ``filter()`` raises ``NotImplementedError``. With all of them plus any other key,
  such as a custom attribute, it raises ``DekerFilterError``.
* ``filter()`` does not access the storage. ``first()`` and ``last()`` do, and return the matching
  array, or ``None`` if nothing matches. Since a filter matches at most one array, both return
  the same result.


Array properties
================

``Array`` and ``VArray`` have the same properties:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Property
     - Value
   * - ``id``
     - The array ID
   * - ``collection``
     - The name of the collection the array belongs to
   * - ``dtype``
     - The type of the array's values
   * - ``fill_value``
     - The value of empty cells
   * - ``shape``
     - The shape, as a tuple of dimension sizes
   * - ``named_shape``
     - The shape, as a tuple of ``(name, size)`` pairs
   * - ``dimensions``
     - The dimensions, as ``Dimension`` and ``TimeDimension`` objects
   * - ``schema``
     - The array's schema
   * - ``primary_attributes``
     - The primary attributes, as an ``OrderedDict``
   * - ``custom_attributes``
     - The custom attributes, as an ``OrderedDict``
   * - ``as_dict``
     - The main information about the array, as a dictionary ready for JSON

``VArray`` has two more:

* ``vgrid``: the number of tiles along each dimension;
* ``arrays_shape``: the shape of each tile.

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 1)}).first()

       print(array.shape)        # (24, 181, 360, 4)
       print(array.named_shape)  # (('day_hours', 24), ('y', 181), ('x', 360), ('weather', 4))
       print(array.fill_value)   # nan


Updating custom attributes
==========================

Change custom attributes with ``update_custom_attributes()``. Pass only the attributes you want to
change; the others keep their values:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")

       for array in collection:
           timestamp = int(array.primary_attributes["dt"].timestamp())
           array.update_custom_attributes({"tm": timestamp})

       array = collection.filter({"dt": datetime(2023, 1, 1)}).first()
       print(array.custom_attributes["tm"])  # 1672531200

Each value must have the type declared in the schema, or be ``None``, otherwise
``DekerValidationError`` is raised. Primary attributes cannot be updated.

``read_meta()`` reads the array's ID and attributes from the storage, which is useful if another
process may have changed them.


Deleting an array
=================

``delete()`` removes an array, its data and its metadata from the storage:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       array = client.get_collection("weather").filter({"dt": datetime(2023, 1, 31)}).first()
       array.delete()

After that, reading, writing or clearing data through this ``Array`` object raises
``DekerInstanceNotExistsError``. Its properties, such as ``shape``, and indexing still work, but
they describe an array that no longer exists.


Managers
========

The collection decides from its schema whether ``create()`` and ``filter()`` work with ``Array`` or
``VArray`` objects, which is what you usually want. For direct access, a collection also has two
managers with the same ``create()`` and ``filter()`` methods:

* ``collection.arrays`` works with ``Array`` objects. In a ``VArray`` collection, these are the
  tiles.
* ``collection.varrays`` works with ``VArray`` objects, and is only available in ``VArray``
  collections.
