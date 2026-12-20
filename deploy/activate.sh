#!/usr/bin/env bash
# The server's half of deploy/ship.py (run as user app): switch to a shipped release.
#
#   bash activate.sh NAME SERVICE...     NAME: the unpacked shipment in ~/app/incoming/NAME (release/ and data/)
#
# Data files replace those in ~/app/data that differ (copied under a temporary name, then renamed, so a program
# never reads half a file). The code becomes ~/app/releases/NAME, unless its code hash (STAMP's `code=` line) is
# the one in use: then nothing is installed and only changed data restarts the services. A new release gets the
# environment synced to its requirements.txt, its service files installed, and `current` switched to it in one
# rename. The services are then restarted if the code or a data file changed (started otherwise). The newest five
# releases are kept, and always the one in use.
set -euo pipefail
cd ~/app
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"    # for systemctl --user over a bare ssh command
NAME=$1
SERVICES=("${@:2}")
NEW="incoming/$NAME"
changed=0

if [ -d "$NEW/data" ]; then
    while IFS= read -r -d '' f; do
        rel=${f#"$NEW/data/"}
        if ! cmp -s "$f" "data/$rel"; then
            mkdir -p "data/$(dirname "$rel")"
            cp "$f" "data/$rel.new"
            mv "data/$rel.new" "data/$rel"
            echo "data: $rel updated"
            changed=1
        fi
    done < <(find "$NEW/data" -type f -print0)
fi

if [ -e current/STAMP ] && [ "$(grep '^code=' current/STAMP)" = "$(grep '^code=' "$NEW/release/STAMP")" ]; then
    echo "code: unchanged, still $(readlink current)"
else
    rm -rf "releases/$NAME"
    mv "$NEW/release" "releases/$NAME"
    ln -s "$HOME/app/data" "releases/$NAME/data"
    ~/.local/bin/uv pip sync --quiet --python venv/bin/python "releases/$NAME/requirements.txt"
    mkdir -p ~/.config/systemd/user
    for s in "${SERVICES[@]}"; do
        cp "releases/$NAME/deploy/services/$s.service" ~/.config/systemd/user/
    done
    systemctl --user daemon-reload
    ln -sfn "releases/$NAME" current.new
    mv -T current.new current
    echo "code: now releases/$NAME"
    changed=1
fi

systemctl --user enable --quiet "${SERVICES[@]}"
if [ "$changed" = 1 ]; then
    systemctl --user restart "${SERVICES[@]}"
else
    systemctl --user start "${SERVICES[@]}"
fi

in_use=$(readlink -f current)
ls -1dt releases/*/ | tail -n +6 | while read -r r; do
    [ "$(readlink -f "$r")" = "$in_use" ] || rm -rf "$r"
done
rm -rf "$NEW"
sleep 3    # a service that fails at once shows as failed, not as starting
for s in "${SERVICES[@]}"; do
    echo "$s: $(systemctl --user is-active "$s" || true)"
done
