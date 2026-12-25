"""Running programs on a rented Linux server: prepare it, send programs there, bring their data back.

The server holds no git checkout and no provider tokens. The laptop sends a role's committed code (`ship`), so the server runs exactly what
commits hold, and code goes only where a role needs it. On the server, everything belongs to user `app`:

    ~/app/releases/<name>/   one shipped release: code, requirements.txt, STAMP; its `data` links to ~/app/data
    ~/app/current            link to the release in use (services start there)
    ~/app/data/              the programs' data (raw recordings, the inputs a role reads), kept across releases
    ~/app/venv/              the Python environment, synced to each release's requirements.txt
    ~/app/secrets.env        keys, when a role needs them (mode 600; systemd reads it, ship never sends it)

Programs run as systemd user services (`services/`): started at boot, restarted 10 s after any exit, and stopped
with SIGINT, so a recorder closes its hour files as it does on Ctrl+C. To go back to an earlier release by hand:
`ln -sfn releases/<name> ~/app/current`, then `systemctl --user restart <services>`.

roles: which code, data files and services each kind of server gets; a test checks that a role's code imports nothing
outside it.
ssh: how this package runs a command on a server (keys only, short timeouts).
provision: prepare a new Ubuntu server once (`provision.sh`, run as root).
ship: send a role's code and data files and switch to them (`activate.sh` does the server's half, and restarts the
services only when the code hash or a data file changed).
pull: copy finished hour files, logs and the probes' CSV files back to the laptop, sha256-checked.
push: send files of data/ to the same paths on the server, sha256-checked; for inputs too big for `ship`.
monitor: the machine's load once a minute (CPU, steal, memory, disk, network, the recorders' own CPU), run on the
server as a service, into data/raw/machine/.

A server is named by an ssh destination, best an alias in ~/.ssh/config (HostName, User app, IdentityFile), so
addresses and key paths stay out of the repo.
"""
