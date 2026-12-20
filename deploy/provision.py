"""Prepare a new Ubuntu server once: run deploy/provision.sh on it as root.

    python -m deploy.provision HOST [--login root]

--login is the user the provider's image lets in: root on most (DigitalOcean, Linode, Vultr), ubuntu on AWS
Lightsail (it runs the script through sudo). From then on, log in as `app` (the host's alias in ~/.ssh/config with
`User app`); a second run is harmless. Takes a few minutes, most of it the package upgrade.
"""
import argparse
import os

from deploy import ssh

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "provision.sh")


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("host", help="ssh destination (an alias in ~/.ssh/config)")
    ap.add_argument("--login", default="root", help="the user to log in as (default root)")
    a = ap.parse_args()
    with open(SCRIPT, "rb") as f:
        script = f.read().replace(b"\r\n", b"\n")    # a Windows checkout may hold it with CRLF
    ssh.run(a.host, "bash -s" if a.login == "root" else "sudo -n bash -s", stdin=script, login=a.login)


if __name__ == "__main__":
    main()
