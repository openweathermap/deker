*****************
Interactive Shell
*****************

The DEKER shell is a Python REPL connected to a storage, for exploring, querying and changing data
interactively. It is based on ptpython_.

.. _ptpython: https://github.com/prompt-toolkit/ptpython

The shell is an optional package: install it with ``pip install deker[shell]`` (see
:doc:`installation`).


Starting the shell
==================

Run ``deker`` with the URI of a storage:

.. code-block:: bash

   deker file:///tmp/deker

You can also run a Python script with the same setup:

.. code-block:: bash

   deker my_script.py


What is available
=================

When the shell starts, it:

* creates a ``Client`` for the storage, as ``client``;
* lists the names of its collections, as ``collections``;
* imports all public DEKER classes, ``numpy`` as ``np``, and ``datetime``;
* runs an ``asyncio`` event loop, so you can use ``async`` and ``await``.

It also has autocompletion, syntax highlighting and all other ptpython features.

Variables
---------

* ``client``: the ``Client`` connected to the storage
* ``collections``: the names of the storage's collections
* ``collection``: the current collection, set with ``use()``
* ``np``: the ``numpy`` module
* ``datetime``: the ``datetime`` module

Functions
---------

* ``use("collection_name")``: gets a collection from the client and stores it in ``collection``
* ``get_global_coll_variable()``: returns ``collection``

Classes
-------

Storage and data access:

* :class:`Client <deker.client.Client>`
* :class:`Collection <deker.collection.Collection>`
* :class:`Array <deker.arrays.Array>`
* :class:`VArray <deker.arrays.VArray>`
* :class:`Subset <deker.subset.Subset>`
* :class:`VSubset <deker.subset.VSubset>`

Schemas:

* :class:`DimensionSchema <deker.schemas.DimensionSchema>`
* :class:`TimeDimensionSchema <deker.schemas.TimeDimensionSchema>`
* :class:`ArraySchema <deker.schemas.ArraySchema>`
* :class:`VArraySchema <deker.schemas.VArraySchema>`
* :class:`AttributeSchema <deker.schemas.AttributeSchema>`
* :class:`Scale <deker.types.public.classes.Scale>`

HDF5 storage options:

* :class:`HDF5Options <deker_local_adapters.storage_adapters.hdf5.hdf5_options.HDF5Options>`
* :class:`HDF5CompressionOpts
  <deker_local_adapters.storage_adapters.hdf5.hdf5_options.HDF5CompressionOpts>`


Screenshots
===========

Using the ``collection`` variable:

.. image:: images/shell_collection.png

Creating a new collection:

.. image:: images/shell_highlight.png

The menu, opened with ``F2``:

.. image:: images/shell_menu.png
   :scale: 45%
