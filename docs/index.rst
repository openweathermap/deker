.. toctree::
   :hidden:
   :caption: Getting Started

   Installation <deker/installation>
   Quickstart <deker/quickstart>
   Core Concepts <deker/concepts>
   Tutorial: Writing in Parallel <deker/parallel_writing>

.. toctree::
   :hidden:
   :caption: User Guide

   Dimensions <deker/dimensions>
   Attributes <deker/attributes>
   Array and VArray <deker/arrays_and_varrays>
   Storage and Collections <deker/collections>
   Creating and Finding Arrays <deker/arrays>
   Reading and Writing Data <deker/reading_writing>
   Concurrency and Locks <deker/locks>
   Chunking and Compression <deker/chunking_compression>
   Maintaining a Storage <deker/maintaining>
   Interactive Shell <deker/shell>
   Connecting to a Server <deker/connecting_to_server>

.. toctree::
   :hidden:
   :caption: Reference

   Client Options <deker/client_options>
   Data Types <deker/data_types>
   Errors <deker/errors>
   FAQ and Troubleshooting <deker/faq>
   Glossary <deker/glossary>
   DEKER Tools <deker/tools>
   DEKER API <deker/api/modules>
   DEKER Tools API <deker/api/deker_tools/modules>

.. toctree::
   :hidden:
   :caption: About Us

   OpenWeather <https://openweathermap.org>
   GitHub Projects <https://github.com/openweathermap>


****************
What is DEKER™?
****************

.. image:: deker/images/logo.png
   :align: right
   :scale: 50%

DEKER is a pure Python storage engine for large collections of multidimensional arrays, scaling
to petabytes and built for highly parallel access.

You describe your arrays once, with named dimensions, coordinates and attributes. Then you store
as many arrays as you need, find each one by its attributes, and read or write any region of it by
coordinates, labels or dates, without loading the rest. Arrays too large for one file are split
into tiles behind the scenes and still used as a single array.

DEKER's name comes from the term *dekeract*, the 10-cube_.

.. _10-cube: https://en.wikipedia.org/wiki/10-cube


A first look
============

An excerpt from the :doc:`deker/quickstart`, storing hourly temperature maps with one array per
day:

.. code-block:: python

   with Client("file:///tmp/deker-quickstart") as client:
       collection = client.create_collection("temperature", schema)

       array = collection.create({"date": datetime(2024, 1, 1)})
       array[:].update(data)                      # write the whole array

       array[12, 51.0, 0.0].read()                # noon, at latitude 51, longitude 0
       array[12, 60.0:50.0, -10.0:2.0].read()     # a region, by coordinates

       collection.filter({"date": datetime(2024, 1, 1)}).first()  # find it again


Is DEKER right for you?
=======================

DEKER is a good fit when:

* you store **many arrays with the same structure**, such as one per day, forecast run or sensor,
  and need to find each one by its attributes;
* your arrays have **meaningful axes**, like coordinates, time or named layers, and you want to
  select data by those values;
* single arrays are **larger than memory**, or several processes need to **write in parallel**;
* you work with ``numpy`` or ``xarray``, such as **geospatial data**, **satellite images**,
  **weather and climate data**, **sensor data** or **machine learning data**.

Consider another tool if:

* you need to search arrays by conditions or ranges of metadata: DEKER finds arrays only by an
  exact match of their primary attributes or ID;
* the structure of your arrays changes over time: a collection's schema cannot be changed;
* you need to store data directly in cloud object storage such as S3: DEKER's local storage is a
  file system, and DEKER relies on POSIX file locks, so it runs on Linux and macOS;
* you only have a few small arrays: plain NumPy or HDF5 files may be simpler.


Where to start
==============

#. :doc:`deker/installation`: install DEKER and its optional packages.
#. :doc:`deker/quickstart`: store, read and find your first array in ten minutes.
#. :doc:`deker/concepts`: understand collections, arrays and virtual arrays, attributes, indexing
   and laziness. Read this before designing your own schema.
#. The **User Guide**, from :doc:`deker/dimensions` to :doc:`deker/locks`: every option in
   depth, built around one worked example.
#. :doc:`deker/parallel_writing`: fill a large virtual array from several processes.
#. :doc:`deker/client_options`, :doc:`deker/data_types` and :doc:`deker/errors`: reference
   tables.
#. :doc:`deker/faq`: fixes for common problems.
#. :doc:`deker/glossary`: look up any term.


Features
========

* **Open source** under GPL 3.0
* Scalable storage of huge virtual arrays via **tiling**
* **Parallel processing** of virtual array tiles
* Own **locking** mechanism for safe parallel reads and writes
* Array level **metadata attributes**
* **Selection by coordinates, labels and dates**, not only by position
* Support for NumPy_ and Xarray_
* Storage level **compression and chunking**, via HDF5

.. _NumPy: https://numpy.org/doc/stable/
.. _Xarray: https://docs.xarray.dev/en/stable/


Source code
===========

DEKER is open source. Its code is published on GitHub:

* https://github.com/openweathermap/deker: DEKER
* https://github.com/openweathermap/deker-local-adapters: local storage
* https://github.com/openweathermap/deker-server-adapters: DEKER server connection
* https://github.com/openweathermap/deker-tools: DEKER Tools

This documentation is published at https://docs.deker.io.
