**********
Attributes
**********

Attributes are named, typed values attached to each array: the date of a forecast, the name of a
sensor, a processing note. There are two kinds:

* **primary attributes** identify an array, like a primary key in a database;
* **custom attributes** describe an array and can be changed at any time.

This page shows how to declare both kinds and the rules each follows. To find arrays by their
attributes, see :doc:`arrays`.


Declaring attributes
====================

Declare attributes in the collection schema, as a list or tuple of ``AttributeSchema``:

.. code-block:: python

   from datetime import datetime

   from deker import AttributeSchema

   attributes = [
       AttributeSchema(name="station", dtype=str, primary=True),
       AttributeSchema(name="date", dtype=datetime, primary=True),
       AttributeSchema(name="note", dtype=str, primary=False),
   ]

Each attribute has a ``name``, unique across all attributes of the schema, a ``dtype`` and a
``primary`` flag. The allowed types are:

* ``int``
* ``float``
* ``complex``
* ``str``
* ``tuple``
* ``datetime.datetime``

Attributes are optional: a schema can have none. However, without primary attributes the only way
to find an array is its ID, so define at least one primary attribute in every schema.


Primary attributes
==================

Primary attributes identify an array within its collection:

* **Required.** Every array must get a value for every primary attribute when it is created.
* **Unique.** No two arrays in a collection can have the same combination of primary attribute
  values. Creating a second one raises ``DekerValidationError``.
* **Immutable.** Their values cannot be changed after the array is created.
* **Searchable.** You find an array by passing the values of **all** its primary attributes to
  ``collection.filter()``. Partial matches are not supported.
* **Ordered.** Their order in the schema is significant: DEKER uses it to build the storage
  path of each array.

In the example above, each array is identified by a station and a date, so there is exactly one
array per station and day.


Custom attributes
=================

Custom attributes carry additional information about an array:

* **Optional.** You can leave out some or all of them when you create an array. Missing values
  are set to ``None``.
* **Mutable.** You can change their values at any time with ``update_custom_attributes()``, as
  long as each value has the declared type (see :doc:`arrays`).
* **Not searchable.** Filtering by custom attributes raises ``NotImplementedError``.

Only the values are mutable: like the rest of the schema, the list of attributes cannot change
after the collection is created.

There is one exception to the optional rule. A ``datetime`` custom attribute that a time
dimension uses as its start value (``start_value="$attribute_name"``) must be given at creation
and cannot be set to ``None``. Changing its value later moves the start of the array's time axis.
See :doc:`dimensions`.


Values and time zones
=====================

Values must match the declared type exactly: an ``int`` attribute does not accept ``1.0`` or
``"1"``. Attributes of type ``datetime.datetime`` are converted to UTC, and a ``datetime`` without
a time zone is taken as UTC. When filtering, you can pass a ``datetime`` attribute either as a
``datetime`` object or as an ISO 8601 string.
