#!/usr/bin/env python3
"""Entry point: python3 ucs_sim.py {gen,analyze,simulate,sweep} ..."""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ucs.cli import main

if __name__ == "__main__":
    sys.exit(main())
