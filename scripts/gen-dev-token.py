#!/usr/bin/env python3
"""
Generate a signed HS256 JWT for local development.

    JWT_SECRET=mysecret python scripts/gen-dev-token.py
    JWT_SECRET=mysecret python scripts/gen-dev-token.py --ttl 3600 --sub alice

Requires: pip install PyJWT  (or: pip install -e 'python-client[dev]')

The gateway honours this token when started with the same JWT_SECRET.
"""
from __future__ import annotations

import argparse
import os
import sys
import time

try:
    import jwt
except ImportError:
    sys.exit("PyJWT not installed. Run: pip install PyJWT")

parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
parser.add_argument("--ttl", type=int, default=3600, help="Token lifetime in seconds (default: 3600)")
parser.add_argument("--sub", default="dev", help="Subject claim (default: dev)")
args = parser.parse_args()

secret = os.environ.get("JWT_SECRET")
if not secret:
    sys.exit("JWT_SECRET environment variable is required")

now = int(time.time())
token = jwt.encode(
    {"sub": args.sub, "iat": now, "exp": now + args.ttl},
    secret,
    algorithm="HS256",
)
print(token)
