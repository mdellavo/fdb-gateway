import os
import sys

# Make the package importable without installing it
sys.path.insert(0, os.path.abspath(".."))

project = "FDB Gateway Client"
author = "Marc DellaVolpe"
release = "0.1.0"

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "sphinx_autodoc_typehints",
]

# Stub out C-extension / generated dependencies so autodoc can import the
# package without a live FDB cluster or compiled grpc binaries.
autodoc_mock_imports = [
    "grpc",
    "fdb",
    "google",
    # The committed proto stubs run descriptor machinery at import time that
    # breaks under mocked google.protobuf — mock the whole subpackage instead.
    "fdb_gateway.proto",
    "fdb_gateway.proto.fdb_gateway_pb2",
    "fdb_gateway.proto.fdb_gateway_pb2_grpc",
]

autodoc_member_order = "bysource"
autodoc_typehints = "description"
always_document_param_types = True

napoleon_google_docstring = True
napoleon_use_param = True
napoleon_use_rtype = True

html_theme = "furo"
html_title = "FDB Gateway Client"
