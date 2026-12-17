*******************************
Tutorial: Writing in Parallel
*******************************

This tutorial fills a large ``VArray`` from several processes at once. Each process computes and
writes its own part of the array, and DEKER's per-tile locks keep the writes safe. You will learn
how to split the work so that processes never wait for each other, and how to handle the lock
errors that occur when they do.

It assumes you know the :doc:`quickstart` and the difference between ``Array`` and ``VArray`` (see
:doc:`arrays_and_varrays`).


What we will build
==================

A global grid with a resolution of 0.1 degrees, ``1800 x 3600`` cells of ``float32``, stored as a
``VArray`` split into 16 tiles of ``450 x 900``. Sixteen worker processes each write one tile.

The whole script is at the end of this page. Because it starts new processes, save it as a
file, such as ``parallel_write.py``, and run it with ``python parallel_write.py``: worker
processes cannot be started from an interactive session on all platforms.


Step 1: Create the collection
=============================

.. code-block:: python

   import numpy as np

   from deker import AttributeSchema, Client, DimensionSchema, Scale, VArraySchema

   URI = "file:///tmp/deker-parallel"

   schema = VArraySchema(
       dimensions=[
           DimensionSchema(name="lat", size=1800, scale=Scale(start_value=89.95, step=-0.1)),
           DimensionSchema(name="lon", size=3600, scale=Scale(start_value=-179.95, step=0.1)),
       ],
       attributes=[AttributeSchema(name="name", dtype=str, primary=True)],
       dtype=np.float32,
       arrays_shape=(450, 900),
   )

   def create_varray():
       with Client(URI) as client:
           collection = client.get_collection("grids")
           if collection is None:
               collection = client.create_collection("grids", schema)
           varray = collection.filter({"name": "demo"}).first()
           if varray is None:
               varray = collection.create({"name": "demo"})
           print(varray.shape, varray.vgrid, varray.arrays_shape)
           # (1800, 3600) (4, 4) (450, 900)

``arrays_shape=(450, 900)`` sets the tile shape, and DEKER computes the grid of ``(4, 4)`` tiles.


Step 2: Split the work along the tiles
======================================

Two writes conflict when they touch the **same tile**, even if they write different cells. So the
best way to split the work is to give each process whole tiles:

.. code-block:: python

   def tile_regions(vgrid, arrays_shape):
       """Return the bounds of every tile, as tuples of slices."""
       regions = []
       for i in range(vgrid[0]):
           for j in range(vgrid[1]):
               regions.append(
                   (
                       slice(i * arrays_shape[0], (i + 1) * arrays_shape[0]),
                       slice(j * arrays_shape[1], (j + 1) * arrays_shape[1]),
                   )
               )
       return regions

With a ``(4, 4)`` grid of ``(450, 900)`` tiles, this gives 16 regions, such as
``(slice(0, 450), slice(0, 900))`` for the first tile.


Step 3: Write a region in a worker
==================================

Each worker process opens **its own** ``Client``. ``Client``, ``Collection`` and array objects
cannot be passed between processes: pass plain values, such as the primary attributes of the
array and the region to write, and look the array up again in the worker.

.. code-block:: python

   def write_region(region):
       with Client(URI) as client:
           varray = client.get_collection("grids").filter({"name": "demo"}).first()

           subset = varray[region]
           data = np.full(subset.shape, region[0].start + region[1].start / 10000, dtype=np.float32)
           subset.update(data)

       return region

The data must have exactly the array's type, here ``float32``. A real worker would compute or load
its data here, for example from a satellite image.


Step 4: Run the workers
=======================

Use ``concurrent.futures.ProcessPoolExecutor`` to run the workers, and wait for all of them:

.. code-block:: python

   from concurrent.futures import ProcessPoolExecutor

   def main():
       create_varray()

       with Client(URI) as client:
           varray = client.get_collection("grids").filter({"name": "demo"}).first()
           regions = tile_regions(varray.vgrid, varray.arrays_shape)

       with ProcessPoolExecutor(max_workers=4) as executor:
           for region in executor.map(write_region, regions):
               print("written", region)

   if __name__ == "__main__":
       main()

The ``if __name__ == "__main__":`` guard is required: on macOS and Windows, each worker process
imports the script, and without the guard it would start workers of its own.

Only four processes run at a time here, which keeps the example light; with whole tiles per
process, you can raise ``max_workers`` up to the number of tiles without any lock conflicts.


Step 5: Check the result
========================

Read back a few cells, one in each of two tiles:

.. code-block:: python

   def check():
       with Client(URI) as client:
           varray = client.get_collection("grids").filter({"name": "demo"}).first()
           print(varray[0, 0].read())       # 0.0:    the first tile
           print(varray[1799, 3599].read())  # 1350.27: the last tile, starting at (1350, 2700)


Handling lock conflicts
=======================

If two processes do write to the same tile at the same time, the second one waits for the tile, up
to ``write_lock_timeout`` seconds (60 by default), then raises ``DekerLockError``. For an
``Array`` written by two processes at once, the second one fails immediately. See
:doc:`locks` for all cases.

When conflicts are possible, for example when regions are not aligned to tiles, retry the write:

.. code-block:: python

   import time

   from deker.errors import DekerLockError

   def update_with_retry(subset, data, attempts=5, delay=1.0):
       for attempt in range(attempts):
           try:
               subset.update(data)
               return
           except DekerLockError:
               if attempt == attempts - 1:
                   raise
               time.sleep(delay)

Retries cost time, so splitting the work by tiles remains the better design.


Tips
====

* **One** ``Client`` **per process.** Create it inside the worker, not in the parent process.
* **Pass values, not objects.** Send primary attributes or IDs and region bounds to workers,
  never ``Client``, ``Collection``, ``Array`` or ``VArray`` objects.
* **Align regions to tiles.** Use ``varray.vgrid`` and ``varray.arrays_shape`` to compute them.
* **Mind the memory.** Each worker holds its own region in memory. Choose the tile size and the
  number of workers so that they fit together, and see :ref:`memory_limit`.
* **Within one process,** DEKER already reads and writes the tiles of a ``VArray`` in parallel
  threads, so you rarely need threads of your own for a single large write. The number of threads
  is set by the ``workers`` option: see :doc:`client_options`.


The whole script
================

.. code-block:: python

   from concurrent.futures import ProcessPoolExecutor

   import numpy as np

   from deker import AttributeSchema, Client, DimensionSchema, Scale, VArraySchema

   URI = "file:///tmp/deker-parallel"

   schema = VArraySchema(
       dimensions=[
           DimensionSchema(name="lat", size=1800, scale=Scale(start_value=89.95, step=-0.1)),
           DimensionSchema(name="lon", size=3600, scale=Scale(start_value=-179.95, step=0.1)),
       ],
       attributes=[AttributeSchema(name="name", dtype=str, primary=True)],
       dtype=np.float32,
       arrays_shape=(450, 900),
   )


   def create_varray():
       with Client(URI) as client:
           collection = client.get_collection("grids")
           if collection is None:
               collection = client.create_collection("grids", schema)
           if collection.filter({"name": "demo"}).first() is None:
               collection.create({"name": "demo"})


   def tile_regions(vgrid, arrays_shape):
       regions = []
       for i in range(vgrid[0]):
           for j in range(vgrid[1]):
               regions.append(
                   (
                       slice(i * arrays_shape[0], (i + 1) * arrays_shape[0]),
                       slice(j * arrays_shape[1], (j + 1) * arrays_shape[1]),
                   )
               )
       return regions


   def write_region(region):
       with Client(URI) as client:
           varray = client.get_collection("grids").filter({"name": "demo"}).first()
           subset = varray[region]
           data = np.full(subset.shape, region[0].start + region[1].start / 10000, dtype=np.float32)
           subset.update(data)
       return region


   def main():
       create_varray()

       with Client(URI) as client:
           varray = client.get_collection("grids").filter({"name": "demo"}).first()
           regions = tile_regions(varray.vgrid, varray.arrays_shape)

       with ProcessPoolExecutor(max_workers=4) as executor:
           for region in executor.map(write_region, regions):
               print("written", region)

       with Client(URI) as client:
           varray = client.get_collection("grids").filter({"name": "demo"}).first()
           print(varray[0, 0].read())        # 0.0
           print(varray[1799, 3599].read())  # 1350.27


   if __name__ == "__main__":
       main()
