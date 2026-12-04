"""Thin entrypoint running the unified FastAPI server in python-neo4j mode."""
import os
import sys
from pathlib import Path

os.environ.setdefault("GRAPH_BACKEND_MODE", "python-neo4j")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python-native"))
from server import app  # noqa: E402, F401
