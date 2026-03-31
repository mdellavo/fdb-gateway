FDB Gateway Client
==================

A Python client for the `FDB Gateway <https://github.com/marcdellavolpe/fdb-gateway>`_ —
a Rust/tonic gRPC server that exposes FoundationDB operations over gRPC.
The client never talks to FDB directly; all operations go through the gateway.

Both synchronous and :mod:`asyncio` interfaces are provided.

.. toctree::
   :maxdepth: 2
   :caption: Contents

   quickstart
   api
