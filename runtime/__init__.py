"""What a long-running program needs around its real work, shared by the trader and the recorders.

process: one copy at a time, a restart after a crash, the API key from .env.
logfile: the plain-text logs, in one format for every program.
"""
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))    # the repository
