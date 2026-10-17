"""Where the fetch scripts read and write, so they run from any directory."""
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")
ENV = os.path.join(ROOT, ".env")


def data(name):
    return os.path.join(DATA, name)
