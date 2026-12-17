************
Installation
************

Install DEKER from PyPI:

.. code-block:: bash

   pip install deker

This installs everything you need to work with a local storage. Optional packages add xarray
support, a connection to DEKER servers and an interactive shell: see `Optional packages`_.


Requirements
============

* **Python** 3.10 to 3.14.
* **Linux or macOS.** DEKER relies on POSIX file locks. It is developed and tested on x86_64 Linux
  and on macOS, and runs in production on x86_64 Linux servers.

.. note::
   DEKER 1.2.0 and later do not support Python 3.9, and neither do ``deker-tools``,
   ``deker-local-adapters``, ``deker-server-adapters`` and ``deker-shell`` 1.2.0 and later. On
   Python 3.9, install ``deker<1.2``.


.. _apple-silicon:

Apple silicon
-------------

DEKER supports the extended precision types ``numpy.float128`` and ``numpy.complex256``, which
NumPy does not provide on Apple silicon (M series) Macs. There, DEKER needs an x86_64 build of
Python, running under the Rosetta_ translator.

To set this up, install an x86_64 Python, for example with ``pyenv`` as described in this guide_,
use it for your project, then install DEKER as usual.

.. _Rosetta: https://developer.apple.com/documentation/apple-silicon/about-the-rosetta-translation-environment
.. _guide: https://sixty-north.com/blog/pyenv-apple-silicon.html


Optional packages
=================

Install optional packages as extras of ``deker``:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Command
     - Adds
   * - ``pip install deker[xarray]``
     - ``xarray``, to read data as ``xarray.DataArray``: see :ref:`Reading as xarray
       <reading-as-xarray>`
   * - ``pip install deker[server-adapters]``
     - ``deker-server-adapters``, to connect to a DEKER server over HTTP: see
       :doc:`connecting_to_server`
   * - ``pip install deker[shell]``
     - ``deker-shell``, an interactive shell for exploring a storage: see :doc:`shell`
   * - ``pip install deker[all]``
     - All of the above

If DEKER is already installed, you can also install these packages on their own, such as
``pip install deker-server-adapters``.


What gets installed
===================

Besides DEKER itself, ``pip install deker`` installs:

* ``deker-local-adapters``, the storage for ``file://`` URIs, with ``h5py`` and ``hdf5plugin``
  for HDF5 files;
* ``deker-tools``, utility functions used by DEKER, which you can also use in your own code: see
  :doc:`tools`;
* ``numpy``, ``attrs``, ``typing-extensions``, ``tqdm`` and ``psutil``.

NumPy 1.26 and later are supported, including NumPy 2.
