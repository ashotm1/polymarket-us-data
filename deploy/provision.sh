#!/usr/bin/env bash
# Prepare a new Ubuntu server for deploy/ (sent by deploy/provision.py and run as root). Safe to run again.
#
# What it sets: all packages updated, security updates installed automatically from then on (no automatic reboot:
# the services come back by themselves after a reboot done by hand); the clock in UTC and kept by NTP (the hour
# files are named by it); a firewall letting only SSH in; SSH by key only; user `app` with the login user's keys,
# whose services run without anyone logged in and start at boot (linger); uv, Python and ~/app/venv for app.
#
# Everything is in one function, read whole before it runs: the script arrives on stdin (bash -s), and a command
# reading stdin would otherwise eat the rest of the script.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
APP=app
PYTHON=3.14

main() {
    echo "== packages"
    apt-get update -q
    apt-get upgrade -yq
    apt-get install -yq unattended-upgrades ufw curl ca-certificates
    printf 'APT::Periodic::Update-Package-Lists "1";\nAPT::Periodic::Unattended-Upgrade "1";\n' \
        > /etc/apt/apt.conf.d/20auto-upgrades

    echo "== clock"
    timedatectl set-timezone UTC
    timedatectl set-ntp true 2>/dev/null || apt-get install -yq chrony    # chrony starts itself
    timedatectl show -p NTP -p NTPSynchronized

    echo "== user $APP"
    id -u "$APP" >/dev/null 2>&1 || useradd --create-home --shell /bin/bash "$APP"
    install -d -m 700 -o "$APP" -g "$APP" "/home/$APP/.ssh"
    # the login user's keys, without the options some images put before them (root's on AWS refuses logins)
    local keys
    keys="$(getent passwd "${SUDO_USER:-root}" | cut -d: -f6)/.ssh/authorized_keys"
    grep -E '^(ssh-|ecdsa-|sk-)' "$keys" > "/home/$APP/.ssh/authorized_keys"
    chown "$APP:$APP" "/home/$APP/.ssh/authorized_keys"
    chmod 600 "/home/$APP/.ssh/authorized_keys"
    loginctl enable-linger "$APP"

    echo "== firewall: SSH only"
    ufw allow OpenSSH
    ufw --force enable

    echo "== ssh: keys only"
    # sshd keeps the first value it reads for a setting, and this file comes before the image's own (50-cloud-init)
    printf 'PasswordAuthentication no\nKbdInteractiveAuthentication no\nPermitRootLogin prohibit-password\n' \
        > /etc/ssh/sshd_config.d/01-keys-only.conf
    sshd -t
    systemctl try-reload-or-restart ssh

    echo "== python for $APP"
    # not `sudo -i`: it escapes the newlines of a multi-line command into line continuations
    sudo -u "$APP" -H bash -c "set -euo pipefail
        cd ~
        [ -x ~/.local/bin/uv ] || curl -LsSf https://astral.sh/uv/install.sh | sh
        ~/.local/bin/uv python install $PYTHON
        ~/.local/bin/uv venv --allow-existing --python $PYTHON ~/app/venv
        mkdir -p ~/app/releases ~/app/data ~/app/incoming"

    echo "== done: $(lsb_release -ds), $(nproc) cores, $(free -m | awk '/Mem:/ {print $2}') MB memory," \
         "$(df -h / | awk 'NR==2 {print $4}') free on /"
}

main </dev/null
