***********************
Storage and Collections
***********************

This page shows how to connect to a storage with a ``Client`` and how to create, get and remove
collections. It also defines the ``weather`` collection that the following pages use as their
running example.


Connecting with a Client
========================

A ``Client`` connects to one storage, given as a URI. For a storage on the local disk, the URI is
``file://`` followed by the path to a directory:

.. code-block:: python

   from deker import Client

   client = Client("file:///tmp/deker")

If the directory does not exist, the ``Client`` creates it. Relative paths work too, but absolute
paths are clearer. To connect to a DEKER server instead, use an ``http://`` or ``https://`` URI:
see :doc:`connecting_to_server`.

A ``Client`` stays open until you close it:

.. code-block:: python

   client.close()

Usually it is easier to use it as a context manager, which closes it on exit:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       ...  # work with the client

A closed ``Client`` can be reopened by entering it again as a context manager, so you can create
it once and use it in several places:

.. code-block:: python

   client = Client("file:///tmp/deker")
   client.close()

   with client:
       ...  # the client is open here

   with client:
       ...  # and here

The ``Client`` accepts options such as a memory limit and lock timeouts: see
:doc:`client_options`.


Creating a collection
=====================

A collection is created from a schema, which you cannot change afterwards. The schema below
describes hourly weather data on a global grid of one degree: each array holds one day of 24
hourly snapshots, with four weather layers per point.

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

   dimensions = [
       TimeDimensionSchema(
           name="day_hours",
           size=24,
           start_value="$dt",
           step=timedelta(hours=1),
       ),
       DimensionSchema(
           name="y",
           size=181,
           scale=Scale(start_value=90.0, step=-1.0, name="lat"),
       ),
       DimensionSchema(
           name="x",
           size=360,
           scale=Scale(start_value=-180.0, step=1.0, name="lon"),
       ),
       DimensionSchema(
           name="weather",
           size=4,
           labels=["temperature", "humidity", "pressure", "wind_speed"],
       ),
   ]

   attributes = [
       AttributeSchema(name="dt", dtype=datetime, primary=True),
       AttributeSchema(name="tm", dtype=int, primary=False),
   ]

   array_schema = ArraySchema(
       dimensions=dimensions,
       attributes=attributes,
       dtype=float,  # stored as numpy.float64; fill_value defaults to nan
   )

   with Client("file:///tmp/deker") as client:
       collection = client.create_collection("weather", array_schema)
       print(collection)  # weather

What each part does:

* ``day_hours`` is a time dimension whose start is taken from each array's ``dt`` attribute, so
  every array covers its own day (see :doc:`dimensions`);
* ``y`` and ``x`` have scales, so you can select data by latitude and longitude;
* ``weather`` has labels, so you can select a layer by name;
* ``dt`` is the primary attribute that identifies each array, and ``tm`` is a custom attribute
  (see :doc:`attributes`).

``create_collection()`` raises ``DekerCollectionAlreadyExistsError`` if a collection with this
name exists. It also accepts storage options, such as chunking and compression, as a third
argument: see :doc:`chunking_compression`.


Getting a collection
====================

Get an existing collection by its name:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       print(collection)  # weather

``get_collection()`` returns ``None`` if the collection does not exist. To create a collection
only if it does not exist yet:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")
       if collection is None:
           collection = client.create_collection("weather", array_schema)

To go through all the collections in a storage, iterate over the ``Client``:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       for collection in client:
           print(collection.name)  # weather


Collection properties
=====================

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")

       print(collection.name)           # weather
       print(collection.array_schema)   # the schema of its arrays
       print(collection.varray_schema)  # the VArray schema, or None for an Array collection
       print(collection.options)        # storage options, such as chunking and compression
       print(collection.path)           # where it is stored
       print(collection.as_dict)        # name, type, schema, options, adapter, metadata version

In a ``VArray`` collection, ``array_schema`` describes the tiles and ``varray_schema`` the virtual
arrays.

``as_dict`` holds a single schema: the ``VArray`` schema if the collection has one, otherwise the
``Array`` schema. It has no ``path``.


Clearing and deleting a collection
==================================

``clear()`` removes all arrays of a collection and their data, and keeps the collection and its
schema. ``delete()`` removes the collection itself as well:

.. code-block:: python

   with Client("file:///tmp/deker") as client:
       collection = client.get_collection("weather")

       collection.clear()   # the collection is now empty
       collection.delete()  # the collection no longer exists

Both cannot be undone.
