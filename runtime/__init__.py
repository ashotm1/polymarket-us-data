"""What a long-running program needs around its real work, shared by the recorders and any other.

process: one copy at a time, a restart after a crash, the API key from .env.
logfile: the plain-text logs, in one format for every program.
codehash: the hash of source code (docstrings and comments left out) that builds stamp their outputs with, to tell when
          a build's code changed.
ROOT, below: the repository's folder.
"""
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))    # the repository
