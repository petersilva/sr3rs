#!/bin/bash

set -euo pipefail

# Trace every command with its line number. This script only ever runs on a
# disposable CI/VM image, so a verbose log costs nothing, and a failing step
# then names the exact line instead of leaving us to guess. stderr is not
# redirected by the calling workflow, so the trace reaches the job log.
PS4='+ ${BASH_SOURCE##*/}:${LINENO}: '
set -x

# apt's progress output runs to thousands of lines and buries everything worth
# reading. Run it quietly, but never silently: on success print one line, on
# failure surface the tail of the log and exit with apt's own status, so
# `set -e` still stops the script AND we can see why.
#
# Logs go to the artifact directory, not /tmp, so they survive in
# cache_sr3rs.tar.gz even when this step is the one that fails.
apt_run() {
    local tag="$1"; shift
    local dir="${HOME}/.cache/sr3rs"
    local log="${dir}/apt_${tag}.log"
    mkdir -p "${dir}"
    if "$@" >"$log" 2>&1; then
        echo "OK: $* (full output: $log)"
    else
        local rc=$?
        echo "FAILED (rc=$rc): $*"
        echo "--- last 60 lines of $log ---"
        tail -60 "$log"
        exit "$rc"
    fi
}

# Flow Test Autoconfig
#
# Script not meant to be run on personal machines (may break some configs)
# Intended use case is a fresh sys (tested on ubuntu18.04desktop)
# which can easily be run in a virtualbox VM.

# later OS versions have later versions of pip that require convincing to actually install.
. /etc/os-release
if [ "${VERSION_ID}" \> "22.04" ]; then
        pip_install="pip3 install --break-system-packages --user "
else
        pip_install="pip3 install "
fi

# Install and configure dependencies
#sudo apt-key adv --keyserver "hkps.pool.sks-keyservers.net" --recv-keys "0x6B73A36E6026DFCA"

if [ "${VERSION_ID}" \> "24.04" ]; then
    # the 26.04 versions of these packages are missing on the main repo.
    sudo add-apt-repository -y ppa:peter-bsqt/ppa
else
    sudo add-apt-repository -y ppa:ssc-hpc-chp-spc/metpx
fi

# Ubuntu 26.04 GitHub runners set `APT::Architecture-Variants "amd64v3"`
# system-wide (actions/runner-images#15409), so apt fetches
# binary-amd64v3/Packages -- which this PPA publishes as 0 bytes. `apt update`
# still exits 0, the index is simply empty, and metpx-* then fail with
# "Unable to locate package". Pin THIS source to the baseline amd64 index,
# which does contain all three packages. Other sources keep amd64v3.
# Skipped on non-amd64 hosts so an ARM runner never gets x86 binaries.
PPA_SRC="$(grep -rl 'ppa.launchpad.*net' /etc/apt/sources.list /etc/apt/sources.list.d/ 2>/dev/null | head -1 || true)"
if [ -z "${PPA_SRC}" ]; then
    # Search both locations: if the entry lives in /etc/apt/sources.list and we
    # only looked in sources.list.d, the guard below would fail on the empty
    # test and the pin would be skipped SILENTLY -- no warning, no sign it
    # never ran. Say it out loud instead.
    echo "WARNING: PPA source entry not found; amd64 pin NOT applied"
fi
# Only intervene where the variant is actually configured. ubuntu-26.04
# runners set it (that is the bug); ubuntu-24.04 runners do not, and there the
# native arch is already amd64, so the pin would be a pointless edit to a
# source we have not otherwise validated. Detect rather than assume.
# NB: this must NOT be `apt-config dump | grep -q`. Under `set -o pipefail`
# (line 3), grep -q exits at the FIRST match and closes the pipe, so
# apt-config dies of SIGPIPE and the pipeline reports 141 -- treated as
# failure even though the key IS present. That silently set HAVE_VARIANTS=0
# on 26.04, skipped the pin, and broke the metpx install. Same trap is
# documented at the `pip3 list` loop further down. Capture first, then test
# the string in pure bash: no pipe, no subprocess, no race.
HAVE_VARIANTS=0
APT_CFG="$(apt-config dump 2>/dev/null || true)"
if [[ "${APT_CFG}" == *Architecture-Variants* ]]; then
    HAVE_VARIANTS=1
fi
echo "--- HAVE_VARIANTS=${HAVE_VARIANTS} (amd64 pin is gated on this)"
if [ -n "${PPA_SRC}" ] && [ "$(dpkg --print-architecture)" = "amd64" ] \
        && [ "${HAVE_VARIANTS}" = "1" ] && ! grep -q '^Architectures:' "${PPA_SRC}"; then
    sudo sed -i '/^Types:/a Architectures: amd64' "${PPA_SRC}"
    if grep -q '^Architectures: amd64' "${PPA_SRC}"; then
        echo "Pinned ${PPA_SRC} to Architectures: amd64 (runner uses amd64v3 variant)"
    else
        # Not a deb822 file (no `Types:` line) -- the pin did not apply. Say so
        # rather than pretend it worked; the diagnostic below shows the format.
        echo "WARNING: could not pin ${PPA_SRC} to amd64 (unexpected format)"
        cat "${PPA_SRC}"
    fi
fi

sudo apt update
# Diagnose the metpx packages BEFORE the upgrade buries this in thousands of
# lines. If the PPA source entry is absent here, `add-apt-repository` reported
# success without apt ever seeing it, and the install below cannot succeed.
echo "=== metpx PPA diagnostic ==="
echo "--- runner apt architecture config:"
# `grep -i Architecture` alone matches every Acquire::IndexTargets line too
# (~6 lines of noise); the variant setting is what we actually need to see.
apt-config dump 2>/dev/null | grep -iE 'variant|^APT::Architecture' || echo "(none)"
echo "--- metpx PPA source entry:"
# Match `ppa.launchpad`, not `peter-bsqt`: 26.04 uses peter-bsqt/ppa but
# 24.04 uses ssc-hpc-chp-spc/metpx, and grepping for the wrong one would print
# a misleading "NONE FOUND (repo not configured)" on a perfectly good 24.04 box.
# -B2: the pin inserts `Architectures:` after `Types:`, which sits TWO lines
# ABOVE the URIs line -- so context above is what proves the pin landed.
grep -rh -B2 -A1 'ppa.launchpad' /etc/apt/sources.list /etc/apt/sources.list.d/ 2>/dev/null || echo "NONE FOUND (repo not configured)"
echo "--- apt-cache policy metpx-sr3c:"
apt-cache policy metpx-sr3c || true
echo "--- apt-cache search metpx:"
apt-cache search metpx 2>/dev/null || true
echo "=== end metpx PPA diagnostic ==="

## NB: no blanket `apt -y upgrade` here. It touched 206 packages (42 of them
# irrelevant to these tests: firefox, php8.5, apache2, mysql, kubectl...) and
# restarted ssh/systemd-journald mid-setup. It is NOT needed for correctness:
# `apt install` below resolves its own dependencies and will pull a newer
# version of anything a requested package actually requires -- see how
# librabbitmq-dev was auto-pulled for metpx-sr3c without being requested.
apt_run deps sudo apt -y install --no-install-recommends python3-pyftpdlib erlang-nox erlang-diameter erlang-eldap findutils \
                    git librabbitmq4 net-tools openssh-client openssh-server python3-pip \
                    rabbitmq-server xattr wget ncftp

# NB: the metpx install below is deliberately NOT quieted -- it is the command
# we are diagnosing, its output is short, and hiding it would defeat the probe
# two blocks above.

sudo apt -y install --no-install-recommends metpx-libsr3c metpx-libsr3c-dev metpx-sr3c

 
# The dependencies that are installed using apt are only available to system default Python versions (e.g. Python 3.8 on Ubuntu 20.04)
# If we are testing on a non-default Python version, we need to ensure these dependencies are still installed, so we use pip.
# See issue #407, #445.  ... we are not installing python sr3. but have not figured out which deps to drop, since we 
# still use plugins in python, and they may have deps.
echo "Checking for missing Python packages and installing with pip"
for PKG in amqp appdirs dateparser flufl.lock humanize jsonpickle netifaces paho-mqtt psutil rangehttpserver watchdog xattr paramiko pyftpdlib net-tools; do
    # NB: two traps here. (1) An assignment fed by a failing command
    # substitution is fatal under `set -e` — that is what the old
    # `if [ "$?" == "0" ]` hid. (2) `grep -q` is unusable under
    # `set -o pipefail`: it exits on the first match, SIGPIPEing
    # `pip3 list`, so the pipeline reports failure even though the
    # package IS installed. Plain `grep` reads all input, so its status
    # survives; `if VAR=...` puts the assignment in a condition context
    # where `set -e` does not apply, and nothing reads `$?` downstream.
    if PKG_INSTALLED="$(pip3 list 2>/dev/null | grep "${PKG}")"; then
        echo "$PKG is already installed"
    else
        ${pip_install} ${PKG}
    fi
done


# Setup basic configs
# ~/.config/sr3 is NOT optional: the C shim (libsr3shim) hardcodes
# `~/.config/sr3/credentials` for its broker password lookup -- see
# `sr3_cpost -h`. Without it the shim logs `No broker password found.` and
# then SEGFAULTS inside the preloaded cp/ln, so posted_by_shim and
# linked_by_shim stay empty and every shim test reads 0. It exists on dev
# machines left over from a Python sr3 install, which is why this only bites
# a fresh CI box.
mkdir -p ~/.config/sarra ~/.config/sr3rs ~/.config/sr3

cat > ~/.config/sarra/default.conf << EOF
expire 7h
declare env FLOWBROKER=localhost
declare env SFTPUSER=${USER}
declare env TESTDOCROOT=${HOME}/sarra_devdocroot
declare env SR3RS_PYTHON_PLUGINS_DIR=${HOME}/sr3
# MQP comes from the job env (flow.yml: matrix.mqp), defaulting to amqp.
# NB: this heredoc is UNQUOTED, so the shell expands the value right here.
# The default keeps the script safe under set -u when run outside the
# workflow. Do NOT put backticks or command substitution in this block --
# they would be executed during expansion.
# Replaces the old hardcoded MQP=amqp plus a post-hoc sed in the mosquitto
# script, which only ever corrected sr3rs and left sarra on amqp -- two
# components, different brokers, same test.
declare env MQP=${MQP:-amqp}
declare env several=3
logEvents after_accept,after_work,on_housekeeping,post,after_post
EOF
cp ~/.config/sarra/default.conf ~/.config/sr3rs


# `set -x` traces assignments, so these would print the generated passwords
# into the job log. Turn the trace off for just these two lines. (The
# credentials heredoc below is safe: xtrace does not print heredoc bodies.)
set +x
ADMIN_PASSWORD=$(openssl rand -hex 6)
OTHER_PASSWORD=$(openssl rand -hex 6)
set -x
cat > ~/.config/sarra/credentials.conf << EOF
amqp://bunnymaster:${ADMIN_PASSWORD}@localhost/
amqp://tsource:${OTHER_PASSWORD}@localhost/
amqp://tsub:${OTHER_PASSWORD}@localhost/
amqp://tfeed:${OTHER_PASSWORD}@localhost/
amqp://anonymous:${OTHER_PASSWORD}@localhost/
amqps://anonymous:anonymous@dd.weather.gc.ca
amqps://anonymous:anonymous@dd1.weather.gc.ca
amqps://anonymous:anonymous@dd2.weather.gc.ca
amqps://anonymous:anonymous@hpfx.collab.science.gc.ca
ftp://anonymous:anonymous@localhost:2121/
EOF
# install into all three: sarra (v2/Python), sr3rs (this Rust build), and sr3
# (the C shim's hardcoded lookup path).
cp ~/.config/sarra/credentials.conf ~/.config/sr3rs
cp ~/.config/sarra/credentials.conf ~/.config/sr3

cat > ~/.config/sarra/admin.conf << EOF
cluster localhost
admin amqp://bunnymaster@localhost/
feeder amqp://tfeed@localhost/
declare source tsource
declare subscriber tsub
declare subscriber anonymous
EOF
cp ~/.config/sarra/admin.conf ~/.config/sr3rs

echo

check_wsl=$(ps --no-headers -o comm 1)

# Manage RabbitMQ
# NB: this was `$(($check_wsl == "init" ))` -- ARITHMETIC expansion, which
# evaluates both operands as unset variable names (0 == 0), so it was always
# true regardless of $check_wsl, and `set -u` then aborted on `systemd: unbound
# variable`.  Compare the process name as a string instead.
if [[ "$check_wsl" == "init" ]]; then
	sudo service rabbitmq-server restart
else
	sudo systemctl restart rabbitmq-server
fi
sudo rabbitmq-plugins enable rabbitmq_management

# delete_user returns non-zero when the user is absent, which is normal on
# a re-run; `set -e` must not treat that as fatal.
sudo rabbitmqctl delete_user guest || true

for USER_NAME in "bunnymaster" "tsource" "tsub" "tfeed" "anonymous"; do
sudo rabbitmqctl delete_user ${USER_NAME} || true
done

# `set -x` was resumed above, so this command would print the generated
# password into the job log. xtrace does not print heredoc bodies (that is
# why the credentials file above is safe) but it DOES print a password that
# appears as a command argument -- silence it here.
set +x
sudo rabbitmqctl add_user bunnymaster ${ADMIN_PASSWORD}
set -x
sudo rabbitmqctl set_permissions bunnymaster ".*" ".*" ".*"
sudo rabbitmqctl set_user_tags bunnymaster administrator

echo

for p in $HOME/.local/bin /usr/local/bin; do

    if [[ ":$PATH:" != *":$p:"* ]]; then
       export PATH=$p:$PATH
    fi
done


# NB: this was `$(($check_wsl == "init" ))` -- ARITHMETIC expansion, which
# evaluates both operands as unset variable names (0 == 0), so it was always
# true regardless of $check_wsl, and `set -u` then aborted on `systemd: unbound
# variable`.  Compare the process name as a string instead.
if [[ "$check_wsl" == "init" ]]; then
	sudo service rabbitmq-server restart
else 
	sudo systemctl restart rabbitmq-server
fi

cd /usr/local/bin
# rabbitmqadmin is only present if a previous run left it here; mv failing
# on a fresh box must not abort the script before the wget below.
sudo mv rabbitmqadmin rabbitmqadmin.1 2>/dev/null || true
sudo wget http://localhost:15672/cli/rabbitmqadmin
sudo chmod 755 rabbitmqadmin
cd 

echo

# Configure users
sr3rs --users declare
echo "dir: +${PWD}+"
git clone --branch pas_sr3rs --single-branch https://github.com/MetPX/sr_insects

# this branch has pclean python plugins with hardlink support.
git clone --branch sr3_tolerate_rust --single-branch https://github.com/metpx/sarracenia.git sr3

