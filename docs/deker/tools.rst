***********
DEKER Tools
***********

``deker-tools`` is a package of utility functions that DEKER uses internally, for converting
sizes, validating paths, handling slices and converting times. It is installed with DEKER, and you
can use it in your own code as well.

.. attention::
   ``deker-tools`` is not part of DEKER's public API and may change significantly in future
   versions.

This page shows the most useful functions. See the :doc:`DEKER Tools API <api/deker_tools/modules>`
for all of them.


``deker_tools.data``
====================

``convert_size_to_human()`` converts a size in bytes into a readable string:

.. code-block:: python

   from deker_tools.data import convert_size_to_human

   print(convert_size_to_human(1052810))  # 1.0 MB


``deker_tools.path``
====================

Functions to check directory paths:

* ``is_empty(path)`` returns whether a directory is empty;
* ``is_path_valid(path)`` checks that a directory path is valid.


``deker_tools.slices``
======================

``create_shape_from_slice()`` computes the shape of the result of an index expression:

.. code-block:: python

   from deker_tools.slices import create_shape_from_slice

   print(create_shape_from_slice((361, 720, 4), (slice(None), slice(None), 0)))  # (361, 720)

``match_slice_size()`` resolves a slice against the length of a dimension, into
``(start, stop, step)``:

.. code-block:: python

   from deker_tools.slices import match_slice_size

   print(match_slice_size(10, slice(10)))  # (0, 10, 1)

``slice_converter`` converts index expressions to strings and back:

.. code-block:: python

   from datetime import datetime

   from deker_tools.slices import slice_converter

   print(slice_converter[5])  # [5]
   print(slice_converter[datetime(2023, 1, 1):datetime(2023, 2, 1), 0.1:0.9:0.05])
   # [`2023-01-01T00:00:00`:`2023-02-01T00:00:00`, 0.1:0.9:0.05]

   print(slice_converter["[5]"])  # 5


``deker_tools.time``
====================

``get_utc()`` converts a ``datetime``, a timestamp or an ISO 8601 string to a UTC ``datetime``. A
``datetime`` without a time zone is taken as UTC. Without an argument, it returns the current UTC
time:

.. code-block:: python

   from datetime import datetime, timedelta, timezone

   from deker_tools.time import get_utc

   print(get_utc(datetime(2023, 7, 26, 15, 42, tzinfo=timezone(timedelta(hours=3)))))
   # 2023-07-26 12:42:00+00:00

   print(get_utc())  # the current time in UTC
