Quickstart
==========

Installation
------------

.. code-block:: bash

   pip install fdb-gateway-client

The gateway server must be reachable before any client call is made.
The easiest way to start the full stack locally is:

.. code-block:: bash

   docker-compose up   # from the repo root

Keys and Values
---------------

All FDB keys are represented as :class:`~fdb_gateway.Key` — a list whose
elements are FDB-tuple-layer-encodable types (``bytes``, ``str``, ``int``,
``float``, ``bool``, ``uuid.UUID``, ``None``).  The list is packed to bytes
with the FDB tuple layer so that keys sort lexicographically.

Values are plain byte strings wrapped in :class:`~fdb_gateway.Value`.

.. code-block:: python

   from fdb_gateway import Key, Value

   key = Key(["users", 42, "email"])
   val = Value(b"alice@example.com")

Synchronous client
------------------

.. code-block:: python

   from fdb_gateway import FdbGatewayClient, Key, Value

   with FdbGatewayClient("localhost:50051") as client:
       # Manual transaction
       with client.start_transaction() as tr:
           tr.set([(Key(["users", 1, "name"]), Value(b"Alice"))])
           results = tr.get([Key(["users", 1, "name"])])
           key, val = results[0]
           print(val.value)  # b"Alice"

       # Range scan
       with client.start_transaction() as tr:
           for key, val in tr.get_range(Key(["users"]), Key(["users", "\xff"])):
               print(key, val)

``@transactional`` decorator
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Mirrors ``fdb.transactional``: creates a transaction, commits on success,
retries on FDB conflict (``ABORTED`` gRPC status), and passes through an
existing transaction when one is provided.

.. code-block:: python

   @client.transactional
   def increment(tr, key: Key) -> None:
       result = tr.get([key])
       n = int.from_bytes(result[0][1].value or b"\x00", "big")
       tr.set([(key, Value((n + 1).to_bytes(8, "big")))])

   counter = Key(["counters", "hits"])
   increment(counter)            # new transaction, auto-commit
   increment(existing_tr, counter)  # pass-through

Async client
------------

:class:`~fdb_gateway.AsyncFdbGatewayClient` provides the same API with
``async``/``await``:

.. code-block:: python

   import asyncio
   from fdb_gateway import AsyncFdbGatewayClient, Key, Value

   async def main():
       async with AsyncFdbGatewayClient("localhost:50051") as client:
           async with await client.start_transaction() as tr:
               await tr.set([(Key(["greetings", 1]), Value(b"hello"))])
               results = await tr.get([Key(["greetings", 1])])
               print(results[0][1].value)  # b"hello"

           # Async range scan
           async with await client.start_transaction() as tr:
               async for key, val in tr.get_range(
                   Key(["greetings"]), Key(["greetings", "\xff"])
               ):
                   print(key, val)

   asyncio.run(main())

The ``@transactional`` decorator works the same way on coroutines:

.. code-block:: python

   @client.transactional
   async def write(tr, key: Key, value: Value) -> None:
       await tr.set([(key, value)])

   await write(Key(["ns", "k"]), Value(b"v"))

Error handling
--------------

All errors surface as :class:`grpc.RpcError`.  The ``@transactional``
decorator automatically retries on ``ABORTED`` (FDB conflict).  All other
status codes propagate to the caller.
