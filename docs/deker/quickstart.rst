**********
Quickstart
**********

This page takes you from an empty directory to storing, reading and finding an array in about
ten minutes. It assumes you have :doc:`installed DEKER <installation>` and know basic NumPy.

We will store **hourly temperature maps**: one array per day, each holding 24 hourly snapshots of a
global grid with one cell per degree of latitude and longitude.

.. tip::
   New terms are linked to the :doc:`glossary`. For the ideas behind each step, read
   :doc:`concepts` after this page.


Step 1: Describe your arrays
============================

All arrays in a :term:`collection` share one :term:`schema`. The schema says what dimensions the
arrays have, what type their values are and which :term:`attributes <attribute>` describe each
array:

.. code-block:: python

   from datetime import datetime

   import numpy as np

   from deker import ArraySchema, AttributeSchema, Client, DimensionSchema, Scale

   dimensions = [
       DimensionSchema(name="hour", size=24),
       DimensionSchema(name="lat", size=181, scale=Scale(start_value=90.0, step=-1.0)),
       DimensionSchema(name="lon", size=360, scale=Scale(start_value=-180.0, step=1.0)),
   ]
   attributes = [
       AttributeSchema(name="date", dtype=datetime, primary=True),
       AttributeSchema(name="source", dtype=str, primary=False),
   ]
   schema = ArraySchema(dimensions=dimensions, attributes=attributes, dtype=np.float32)

What this means:

* Every array has the shape ``(24, 181, 360)``: hour, latitude, longitude.
* The ``lat`` and ``lon`` dimensions have a :term:`scale`, so you can later select data by
  coordinates (``51.0``) instead of by position (``39``).
* ``date`` is a :term:`primary attribute <primary attribute>`: it identifies each array, and you
  use it to find the array later.
* ``source`` is a :term:`custom attribute <custom attribute>`: free-form information you can
  change at any time.

.. attention::
   A schema cannot be changed after the collection is created. Take a moment to think about the
   dimensions you need, and their order: see :ref:`concepts-dimension-order`.


Step 2: Create a collection
===========================

A :term:`client` connects to a storage, given as a :term:`URI`. ``file://`` means a directory on
the local disk, which is created if it does not exist:

.. code-block:: python

   client = Client("file:///tmp/deker-quickstart")

   collection = client.get_collection("temperature")
   if collection is None:
       collection = client.create_collection("temperature", schema)
   print(collection)  # temperature

``get_collection()`` returns ``None`` when the collection does not exist, and
``create_collection()`` raises ``DekerCollectionAlreadyExistsError`` when it does. Checking first
makes the script safe to run twice.

The client stays open until you call ``client.close()``. In scripts, you can also use it as a
context manager, ``with Client(...) as client:``, which closes it for you, as in
`The whole script`_ below.


Step 3: Create an array
=======================

.. code-block:: python

   array = collection.create({"date": datetime(2024, 1, 1)}, {"source": "demo"})

   print(array.shape)        # (24, 181, 360)
   print(array.named_shape)  # (('hour', 24), ('lat', 181), ('lon', 360))

The first dictionary holds the primary attributes, which are required. The second holds the
custom attributes, which are optional.

The array now exists in the storage, but holds no data yet: reading it would return its
:term:`fill value` (``nan`` for floats) everywhere.


Step 4: Write data
==================

Indexing an array with ``[...]`` gives a :term:`subset`, which is the object that reads and writes
data. ``array[:]`` is the whole array:

.. code-block:: python

   data = np.zeros(array.shape, dtype=np.float32)
   data[:] = np.arange(24, dtype=np.float32)[:, None, None]  # value = hour of the day

   array[:].update(data)

The shape of the data must match the shape of the subset. You can write a part of an array the
same way, for example ``array[12].update(...)`` with data of shape ``(181, 360)``.


Step 5: Read data
=================

Select data by position, or by scale values, then call ``read()`` to get a NumPy array:

.. code-block:: python

   print(array[12, 51.0, 0.0].read())  # 12.0  (noon, at lat 51, lon 0)

   region = array[12, 60.0:50.0, -10.0:2.0]
   print(region.shape)                 # (10, 12)
   print(region.read().mean())         # 12.0

Note two rules of :term:`fancy indexing`:

* The ``stop`` value is excluded, as in Python slices: ``60.0:50.0`` selects latitudes ``60``
  to ``51``.
* ``lat`` goes from ``90`` down to ``-90``, so a latitude slice goes from north to south.


Step 6: Find the array again
============================

Later, possibly in another process, find the array by **all** its primary attributes:

.. code-block:: python

   same = collection.filter({"date": datetime(2024, 1, 1)}).first()

   print(same.id == array.id)    # True
   print(same.custom_attributes)  # OrderedDict({'source': 'demo'})

``first()`` returns ``None`` if no array matches.


Step 7: Clean up
================

.. code-block:: python

   collection.delete()  # removes the collection, its arrays and their data
   client.close()


The whole script
================

.. code-block:: python

   from datetime import datetime

   import numpy as np

   from deker import ArraySchema, AttributeSchema, Client, DimensionSchema, Scale

   dimensions = [
       DimensionSchema(name="hour", size=24),
       DimensionSchema(name="lat", size=181, scale=Scale(start_value=90.0, step=-1.0)),
       DimensionSchema(name="lon", size=360, scale=Scale(start_value=-180.0, step=1.0)),
   ]
   attributes = [
       AttributeSchema(name="date", dtype=datetime, primary=True),
       AttributeSchema(name="source", dtype=str, primary=False),
   ]
   schema = ArraySchema(dimensions=dimensions, attributes=attributes, dtype=np.float32)

   with Client("file:///tmp/deker-quickstart") as client:
       collection = client.get_collection("temperature")
       if collection is None:
           collection = client.create_collection("temperature", schema)

       array = collection.create({"date": datetime(2024, 1, 1)}, {"source": "demo"})

       data = np.zeros(array.shape, dtype=np.float32)
       data[:] = np.arange(24, dtype=np.float32)[:, None, None]
       array[:].update(data)

       print(array[12, 51.0, 0.0].read())

       same = collection.filter({"date": datetime(2024, 1, 1)}).first()
       print(same.id == array.id)

       collection.delete()


Next steps
==========

* :doc:`concepts` explains the model behind these steps: collections, arrays and virtual
  arrays, attributes, indexing and laziness.
* The User Guide covers every option in depth: :doc:`dimensions`, :doc:`attributes` and
  :doc:`arrays_and_varrays` for designing a schema, then :doc:`collections`, :doc:`arrays` and
  :doc:`reading_writing` for working with data.
