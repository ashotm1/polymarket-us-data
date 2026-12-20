"""What each kind of server gets.

A role lists the code it runs (packages and root files, as repo paths; deploy/ itself is in every role, since the
server's half of `ship` and the service files live there), the files under data/ its programs read (sent as they
are on the laptop at ship time), and its services (deploy/services/<name>.service). tests/deploy/test_roles.py
checks that a role's code imports nothing outside the role.

recorders: the websocket and score recorders. The websocket recorder reads data/derived/league_stats.csv (which
leagues to record; rebuilt weekly on the laptop with markets.csv) once at start, so a newer one takes effect at the
next ship, which restarts the services when a data file changed. It also needs the API key (POLYMARKET_KEY_ID and
POLYMARKET_SECRET_KEY in ~/app/secrets.env): it opens a signed websocket. The score recorder needs no key. Two
probes run beside them: the exchange's latency once a minute (polymarket.latency) and the machine's load
(deploy.monitor), each into its own folder of data/raw.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Role:
    code: tuple[str, ...]        # repo paths: packages and root files
    data: tuple[str, ...]        # paths under data/
    services: tuple[str, ...]    # names of deploy/services/<name>.service


ROLES = {
    "recorders": Role(code=("deploy", "polymarket", "recorder", "runtime", "requirements.txt"),
                      data=("derived/league_stats.csv",),
                      services=("recorder-ws", "recorder-scores", "latency", "machine")),
}
