**********************
Connecting to a Server
**********************

Besides local storage, DEKER can work with data on a DEKER server, such as OpenWeather_'s DEKER
infrastructure. The ``deker-server-adapters`` package handles the connection over HTTP, using
httpx_. Your code is the same as with a local storage: only the URI changes.

.. _OpenWeather: https://openweathermap.org
.. _httpx: https://www.python-httpx.org/

The server adapters are an optional package: install them with
``pip install deker[server-adapters]`` (see :doc:`installation`). Once installed, DEKER finds and
uses them automatically.


Connecting
==========

Create the ``Client`` with an ``http://`` or ``https://`` URI:

.. code-block:: python

   from deker import Client

   client = Client("https://{url-to-deker-server}")

If the server requires authentication, add the credentials to the URI:

.. code-block:: python

   client = Client("https://{username}:{password}@{url-to-deker-server}")

Then work with collections and arrays as described in the rest of this documentation.


Configuring the HTTP client
===========================

To change how the HTTP client behaves, pass ``httpx`` settings as a dictionary in the
``httpx_conf`` argument of the ``Client``:

.. code-block:: python

   import httpx

   from deker import Client

   limits = httpx.Limits(max_keepalive_connections=5, max_connections=10)
   client = Client(
       "https://{url-to-deker-server}",
       httpx_conf={"http2": True, "timeout": 10, "limits": limits},
   )

The server adapters use these settings by default:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Setting
     - Type
     - Default
   * - ``verify``
     - ``bool``
     - ``True``
   * - ``http2``
     - ``bool``
     - ``False``
   * - ``timeout``
     - ``int``, ``float`` or ``None``
     - ``None``, no timeout

See the `httpx client documentation`_ for all settings.

.. _httpx client documentation: https://www.python-httpx.org/api/#client


Errors
======

Besides the usual DEKER errors, the server adapters raise these, from
``deker_server_adapters.errors``:

.. py:exception:: DekerServerError(response: Response, message: str)

   Bases: ``DekerBaseApplicationError``

   Raised for server errors without a more specific error, such as a 5xx status.

   :param response: The httpx response
   :param message: The error message

.. py:exception:: DekerTimeoutServer

   Bases: ``DekerServerError``

   Raised on a timeout: an httpx timeout, or a 504 status.

.. py:exception:: DekerBaseRateLimitError(message: str, limit: Optional[int], remaining: Optional[int], reset: Optional[int])

   Bases: ``DekerBaseApplicationError``

   The base of the rate limit errors below.

   :param message: The error message
   :param limit: The user's limit of requests per second
   :param remaining: The number of requests left in the current second
   :param reset: When the limit is reset

.. py:exception:: DekerRateLimitError

   Bases: ``DekerBaseRateLimitError``

   Raised when the user's rate limit is exceeded.

.. py:exception:: DekerDataPointsLimitError

   Bases: ``DekerBaseRateLimitError``

   Raised when a requested subset exceeds the user's quota of data points.

When the server runs as a cluster, these errors can also occur:

.. py:exception:: DekerClusterError

   Bases: ``DekerServerError``

   Raised when the cluster configuration is invalid: no leader node was found, or a server listed
   in the URI did not answer in cluster mode.

.. py:exception:: InvalidConfigHash

   Bases: ``DekerBaseApplicationError``

   Raised when the cluster configuration changed during a request. The client has already loaded
   the new configuration, so retrying the operation usually succeeds.

.. py:exception:: FilteringByIdInClusterIsForbidden

   Bases: ``DekerBaseApplicationError``

   Raised by ``filter({"id": ...})`` in a cluster, for a collection with primary attributes. The
   cluster places arrays by their primary attributes, so it cannot find them by ID: filter by the
   primary attributes instead.

.. py:exception:: HashRingError

   Bases: ``DekerBaseApplicationError``

   Raised when the client cannot find which node holds an array. This points to a problem in the
   cluster configuration.
