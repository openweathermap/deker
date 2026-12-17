# DEKER™

![image](docs/deker/images/logo_50.png)

[![PyPI version shields.io](https://img.shields.io/pypi/v/deker.svg?color=0)](https://pypi.python.org/pypi/deker/)
[![PyPI pyversions](https://img.shields.io/pypi/pyversions/deker.svg)](https://pypi.python.org/pypi/deker/)
[![GitHub license](https://badgen.net/github/license/openweathermap/deker)](https://github.com/openweathermap/deker/blob/main/LICENSE)
[![codecov](https://codecov.io/gh/openweathermap/deker/branch/main/graph/badge.svg?token=Z040BQWIOR)](https://codecov.io/gh/openweathermap/deker)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

DEKER is a pure Python storage engine for large collections of multidimensional arrays, scaling to
petabytes and built for highly parallel access.

You describe your arrays once, with named dimensions, coordinates and attributes. Then you store as
many arrays as you need, find each one by its attributes, and read or write any region of it by
coordinates, labels or dates, without loading the rest. Arrays too large for one file are split
into tiles behind the scenes and still used as a single array.

DEKER's name comes from the term *dekeract*, the [10-cube](https://en.wikipedia.org/wiki/10-cube).

**Documentation: https://docs.deker.io**

## Features

* **Open source** under GPL 3.0
* Scalable storage of huge virtual arrays via **tiling**
* **Parallel processing** of virtual array tiles
* Own **locking** mechanism for safe parallel reads and writes
* Array level **metadata attributes**
* **Selection by coordinates, labels and dates**, not only by position
* Support for [NumPy](https://numpy.org/doc/stable/) and [Xarray](https://docs.xarray.dev/en/stable/)
* Storage level **compression and chunking**, via HDF5

## Installation

DEKER needs Python 3.10 to 3.14, on Linux or macOS:

```bash
pip install deker
```

Optional extras add xarray support (`deker[xarray]`), a connection to DEKER servers
(`deker[server-adapters]`) and an interactive shell (`deker[shell]`), or all of them (`deker[all]`).
On Apple silicon Macs, DEKER needs an x86_64 Python: see
[Installation](https://docs.deker.io/deker/installation.html).

> **Note:** DEKER 1.2.0 and later do not support Python 3.9. On Python 3.9, install `deker<1.2`.

## Quick start

Store hourly temperature maps, one array per day, then read them back by coordinates:

```python
from datetime import datetime

import numpy as np

from deker import ArraySchema, AttributeSchema, Client, DimensionSchema, Scale

dimensions = [
    DimensionSchema(name="hour", size=24),
    DimensionSchema(name="lat", size=181, scale=Scale(start_value=90.0, step=-1.0)),
    DimensionSchema(name="lon", size=360, scale=Scale(start_value=-180.0, step=1.0)),
]
attributes = [AttributeSchema(name="date", dtype=datetime, primary=True)]
schema = ArraySchema(dimensions=dimensions, attributes=attributes, dtype=np.float32)

with Client("file:///tmp/deker-quickstart") as client:
    collection = client.get_collection("temperature")
    if collection is None:
        collection = client.create_collection("temperature", schema)

    array = collection.create({"date": datetime(2024, 1, 1)})

    data = np.zeros(array.shape, dtype=np.float32)
    data[:] = np.arange(24, dtype=np.float32)[:, None, None]  # value = hour of the day
    array[:].update(data)

    print(array[12, 51.0, 0.0].read())  # 12.0: noon, at latitude 51, longitude 0

    same = collection.filter({"date": datetime(2024, 1, 1)}).first()
    print(same.id == array.id)  # True

    collection.delete()
```

Next, follow the [Quickstart](https://docs.deker.io/deker/quickstart.html) and read
[Core Concepts](https://docs.deker.io/deker/concepts.html) to understand collections, arrays and
virtual arrays, attributes and indexing before designing your own schema.

## Source code

DEKER's components are published as separate packages:

* [deker](https://github.com/openweathermap/deker): DEKER
* [deker-local-adapters](https://github.com/openweathermap/deker-local-adapters): local storage
* [deker-server-adapters](https://github.com/openweathermap/deker-server-adapters): DEKER server connection
* [deker-tools](https://github.com/openweathermap/deker-tools): utilities
