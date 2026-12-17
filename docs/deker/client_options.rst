**************
Client Options
**************

Besides the storage URI, ``Client`` accepts the options below. They must be passed as keyword
arguments:

.. code-block:: python

   from deker import Client

   client = Client("file:///tmp/deker", memory_limit="4G", loglevel="INFO")
   client.close()

.. list-table::
   :header-rows: 1
   :widths: 35 20 45

   * - Option
     - Default
     - Purpose
   * - `memory_limit`_
     - all memory
     - The most memory one operation may use
   * - `skip_collection_create_memory_check`_
     - ``False``
     - Skip the memory check when creating a collection
   * - `write_lock_timeout`_
     - ``60``
     - How long a writer waits for locks, in seconds
   * - `write_lock_check_interval`_
     - ``1``
     - How often a waiting writer checks the locks, in seconds
   * - `workers`_
     - CPU count + 4
     - The number of threads for parallel work
   * - `executor`_
     - ``None``
     - Your own thread pool, instead of DEKER's
   * - `loglevel`_
     - ``"ERROR"``
     - The logging level of DEKER's loggers

A ``Client`` connected to a DEKER server accepts more options: see :doc:`connecting_to_server`.


.. _memory_limit:

``memory_limit``
================

DEKER works with arrays that can be larger than memory. Instead of letting a process run out of
memory, it checks the size of the data **before** allocating it, and raises ``DekerMemoryError``
if the data does not fit. It checks when you:

* create a collection: one array of the schema must fit;
* create a subset, such as ``array[:]``: the selected region must fit;
* call ``read_xarray()``.

The data must fit both within ``memory_limit`` and within the memory currently available on the
machine, RAM plus swap. By default, ``memory_limit`` is the total RAM plus swap of the machine.

Set a lower limit as a number of bytes, or as a string with a unit: ``K``, ``M``, ``G`` or ``T``,
in either case. The number must be an integer:

.. code-block:: python

   client = Client("file:///tmp/deker", memory_limit="4G")  # 4 gigabytes
   client.close()

   client = Client("file:///tmp/deker", memory_limit=4096)  # 4096 bytes
   client.close()

A limit of ``0`` or less, or above the machine's total memory, means the machine's total memory.

.. note::
   When DEKER runs in a container with a memory limit, such as in Docker, set ``memory_limit`` to
   the container's limit. Otherwise DEKER sees the memory of the host, and the container may be
   killed for using too much memory.


``skip_collection_create_memory_check``
=======================================

Of the three memory checks, the ones on subsets and ``read_xarray()`` protect against running out
of memory and always run. The check at collection creation only warns you early that whole arrays
of the schema will not fit in memory. If you never need to load whole arrays, for example with a
large ``VArray`` that you always read piece by piece, skip it:

.. code-block:: python

   client = Client("file:///tmp/deker", skip_collection_create_memory_check=True)
   client.close()


``write_lock_timeout``
======================

When a write meets a lock that makes it wait, such as an ``Array`` that is being read, the writer
waits up to this many seconds for the lock to be released, then raises ``DekerLockError``. Some
conflicts do not wait at all: see :doc:`locks`.

.. code-block:: python

   client = Client("file:///tmp/deker", write_lock_timeout=120)
   client.close()

The value is an ``int``, in seconds.


``write_lock_check_interval``
=============================

While a writer waits for a lock, it sleeps for this many seconds between checks:

.. code-block:: python

   client = Client("file:///tmp/deker", write_lock_check_interval=5)
   client.close()

The value is an ``int``, in seconds.


``workers``
===========

DEKER uses a thread pool to process the tiles of a ``VArray`` in parallel. This option sets the
number of threads in DEKER's own pool. The default is the number of CPUs plus 4:

.. code-block:: python

   client = Client("file:///tmp/deker", workers=8)
   client.close()

It has no effect if you pass your own ``executor``.


``executor``
============

To use your own thread pool instead of DEKER's, pass a ``concurrent.futures.ThreadPoolExecutor``,
or an executor based on it:

.. code-block:: python

   from concurrent.futures import ThreadPoolExecutor

   executor = ThreadPoolExecutor(max_workers=8)
   client = Client("file:///tmp/deker", executor=executor)

   client.close()
   executor.shutdown()  # DEKER does not shut down an executor it did not create

DEKER shuts down its own pool when the ``Client`` is closed, but leaves yours running: shut it down
yourself when you no longer need it.


``loglevel``
============

DEKER's loggers log at the ``"ERROR"`` level by default. Set another standard logging level when
you create the ``Client``:

.. code-block:: python

   client = Client("file:///tmp/deker", loglevel="INFO")
   client.close()

The level applies to all DEKER loggers in the process, and each new ``Client`` sets it again, so
the most recently created ``Client`` decides it. To change it later, use ``set_logging_level()``:

.. code-block:: python

   from deker.log import set_logging_level

   set_logging_level("INFO")
