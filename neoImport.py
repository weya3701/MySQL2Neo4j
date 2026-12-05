"""Compatibility entry point: ``python neoImport.py yaml/demo.yaml``."""

import sys

from neo4jmodels.cli import main

if __name__ == "__main__":
    sys.exit(main())
