"""Measurements of a machine for the server trial: how fast it builds, and how fast it reads its storage.

Each runs on the server it measures, over one recorded day sent there by deploy.push (the same day everywhere, so
the machines compare), while the recorders run beside it as they would in use.

sweep: the day's builds (raw hours to Parquet, book tables to the level cache) at a series of worker counts, with the
       lowest MemAvailable (data/bench/sweep.csv).
bucket: the same files read from the provider's bucket and from the machine's own disk with its page cache dropped
       (data/bench/bucket.csv).
Not checked by mypy: it calls untyped builders.

Shipped with the role `bench` (the recorders' code and services, plus what the builds need), and run over ssh in the
background, since a run outlives the connection:
    ssh HOST 'cd ~/app/current && nohup ~/app/venv/bin/python -m bench.sweep --day D > ~/app/data/bench.log 2>&1 &'
The bucket's keys go in ~/app/secrets.env, which an ssh command does not read: put `set -a; . ~/app/secrets.env;
set +a;` before the python. Results in ~/app/data/bench/ (copied back with scp; deploy.pull takes only raw/).

The machine's load during a run (CPU, steal, memory, the recorders' own CPU) is in data/raw/machine (deploy.monitor),
and whether the recorder fell behind shows in recorder.compare over the hours of the run.
"""
