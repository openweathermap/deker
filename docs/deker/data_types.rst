**********
Data Types
**********

This page lists the data types you can use as the ``dtype`` of an ``ArraySchema`` or
``VArraySchema``, with their sizes, ranges and default fill values. For how to choose a type and a
fill value, see :doc:`arrays_and_varrays`.

All values of all arrays in a collection have the same type. Python types are converted to their
NumPy equivalents: ``int`` to ``numpy.int64``, ``float`` to ``numpy.float64`` and ``complex`` to
``numpy.complex128``.


Supported types
===============

Signed integers
---------------

.. list-table::
   :header-rows: 1
   :widths: 40 10 50

   * - Type and aliases
     - Bytes
     - Range
   * - ``numpy.int8``, ``numpy.byte``
     - 1
     - -128 to 127
   * - ``numpy.int16``, ``numpy.short``
     - 2
     - -32768 to 32767
   * - ``numpy.int32``, ``numpy.intc``
     - 4
     - -2147483648 to 2147483647
   * - ``numpy.int64``, ``numpy.longlong``, ``numpy.intp``, ``numpy.int_``, Python ``int``
     - 8
     - -9223372036854775808 to 9223372036854775807


Unsigned integers
-----------------

.. list-table::
   :header-rows: 1
   :widths: 40 10 50

   * - Type and aliases
     - Bytes
     - Range
   * - ``numpy.uint8``, ``numpy.ubyte``
     - 1
     - 0 to 255
   * - ``numpy.uint16``, ``numpy.ushort``
     - 2
     - 0 to 65535
   * - ``numpy.uint32``, ``numpy.uintc``
     - 4
     - 0 to 4294967295
   * - ``numpy.uint64``, ``numpy.uint``, ``numpy.uintp``, ``numpy.ulonglong``
     - 8
     - 0 to 18446744073709551615


Floating point
--------------

.. list-table::
   :header-rows: 1
   :widths: 40 10 50

   * - Type and aliases
     - Bytes
     - Range
   * - ``numpy.float16``, ``numpy.half``
     - 2
     - ±65504
   * - ``numpy.float32``, ``numpy.single``
     - 4
     - ±3.4028235 × 10\ :sup:`38`
   * - ``numpy.float64``, ``numpy.double``, Python ``float``
     - 8
     - ±1.7976931348623157 × 10\ :sup:`308`
   * - ``numpy.float128``, ``numpy.longdouble``
     - 16
     - ±1.189731495357231765 × 10\ :sup:`4932`


Complex
-------

The range applies to the real and the imaginary part.

.. list-table::
   :header-rows: 1
   :widths: 40 10 50

   * - Type and aliases
     - Bytes
     - Range
   * - ``numpy.complex64``, ``numpy.csingle``
     - 8
     - ±3.4028235 × 10\ :sup:`38`
   * - ``numpy.complex128``, ``numpy.cdouble``, Python ``complex``
     - 16
     - ±1.7976931348623157 × 10\ :sup:`308`
   * - ``numpy.complex256``, ``numpy.clongdouble``
     - 32
     - ±1.189731495357231765 × 10\ :sup:`4932`

.. note::
   ``numpy.float128`` and ``numpy.complex256`` depend on the platform. NumPy does not provide them
   on Apple silicon, which is why DEKER needs an x86_64 Python there: see :doc:`installation`.


Size of an array
================

The space an array takes in memory is the number of its cells times the size of its type. For an
array of shape ``(10, 10, 10)``, that is 1000 cells:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Type
     - Size
   * - ``numpy.int32``, 4 bytes
     - 4000 bytes, about 3.9 KB
   * - ``numpy.float64``, 8 bytes
     - 8000 bytes, about 7.8 KB
   * - ``numpy.complex128``, 16 bytes
     - 16000 bytes, about 15.6 KB

This is also the size of the data DEKER checks against the memory limit when you select a region:
see :ref:`memory_limit`. On disk, chunking and compression can make files smaller: see
:doc:`chunking_compression`.


Default fill values
===================

If a schema does not set ``fill_value``, DEKER chooses one from the type:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Type
     - Default fill value
   * - Signed integers
     - The smallest value of the type, such as ``-128`` for ``numpy.int8``
   * - Unsigned integers
     - ``0``
   * - Floating point and complex
     - ``nan``

A fill value you set must have the array's type, and must never appear in your real data.
