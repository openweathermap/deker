*********************
Concurrency and Locks
*********************

DEKER is safe to use from several processes at the same time, on the same storage, and from
several threads with one exception: see `Threads and VArray writes`_. It protects arrays with
file locks. This page explains which operations lock what, what happens when two operations
conflict, and how to recover from a crashed process.

The locks described here are those of the local file storage (``file://`` URIs).


.. _locks:

How locking works
=================

DEKER uses two kinds of locks:

* **Read locks** are shared. Any number of threads and processes can read the same array at the
  same time.
* **Write locks** are exclusive. While an array is being written, no other thread or process can
  read or write it, except as described in `Threads and VArray writes`_.

``read()`` and ``read_xarray()`` take read locks. ``update()``, ``clear()`` and
``update_custom_attributes()`` take write locks.

When an operation meets a lock, it either fails at once with ``DekerLockError`` or waits for the
lock to be released:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Situation
     - Result
   * - Reading an ``Array`` that is being written
     - ``DekerLockError`` is raised immediately
   * - Writing an ``Array`` that is being written by another thread or process
     - ``DekerLockError`` is raised immediately
   * - Writing an ``Array`` that is being read
     - The writer waits until the reads are finished, up to ``write_lock_timeout`` seconds, then
       raises ``DekerLockError``. While it waits, new reads of this ``Array`` are rejected.
   * - Writing a ``VSubset`` within one tile that is being read or written
     - The writer retries until the tile is released, up to ``write_lock_timeout`` seconds, then
       raises ``DekerLockError``
   * - Writing a ``VSubset`` that spans several tiles, one of which is being read or written
     - ``DekerLockError`` is raised after ``write_lock_timeout`` seconds, even if the tile is
       released sooner. All that time, the writer keeps the other tiles locked.

``write_lock_timeout`` defaults to 60 seconds, and a waiting writer checks the locks every
``write_lock_check_interval`` seconds, 1 by default. Both are ``Client`` options: see
:doc:`client_options`.

Since some conflicts fail at once, code that reads and writes the same arrays from several
processes should be ready to catch ``DekerLockError`` and retry.


Writing a VArray in parallel
============================

A ``VArray`` is locked per tile, not as a whole. Several processes can update the same ``VArray``
at the same time, as long as the regions they write do not touch the same tiles.

Two regions that do not overlap, but fall into the same tile, still conflict. To write a
``VArray`` from several processes, give each process a region made of whole tiles, for example by
splitting the work along the tile grid (``varray.vgrid`` and ``varray.arrays_shape``).


Threads and VArray writes
=========================

The locks protect operations of different processes from each other, and ``Array`` operations of
different threads. They do not protect other threads of a process from a ``VArray`` write of that
same process: while the write runs, these threads can read and update the tiles it is writing,
without ``DekerLockError``. A thread can then read data that is about to be overwritten, and its
own update can be overwritten by the ``VArray`` write.

Do not let other threads use the tiles that a ``VArray`` write of the same process is writing.


Recovering from a crashed process
=================================

Read locks and ``VArray`` write locks are kept as small files next to the data. If a process is
killed while it holds such a lock, the file stays behind and keeps blocking the affected arrays:

* after a read, writes to the array wait until they time out, then raise ``DekerLockError``;
* after a ``VArray`` write, reads and ``Array`` writes of the affected tiles raise
  ``DekerLockError`` at once, and ``VArray`` writes to them time out.

When no other process is using the storage, remove these leftover lock files with
``clear_locks()``:

.. code-block:: python

   from deker import Client

   with Client("file:///tmp/deker") as client:
       client.clear_locks()  # prints the number of lock files removed

To clear the locks of one collection only, pass its name: ``client.clear_locks("weather")``.

.. attention::
   Only call ``clear_locks()`` when no other process is working with the storage: it also removes
   the locks of operations still in progress.
