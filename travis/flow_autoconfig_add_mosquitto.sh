
#
# Script not meant to be run on personal machines (may break some configs)
# Intended use case is a fresh sys (tested on ubuntu18.04desktop)
# which can easily be run in a virtualbox VM.

# running C components which do not support mqtt. So need to run rabbitmq setup first,
# then add the mosquitto setup.

# Install and configure dependencies
sudo apt -y install mosquitto mosquitto-clients

# Setup basic configs
mkdir -p ~/.config/sr3 ~/.config/sr3rs

# NB: MQP is deliberately NOT touched here. It is a RUN option, set by
# flow.yml (matrix.mqp -> env.MQP) and written into default.conf by
# flow_autoconfig.sh BEFORE this script runs. This script only decides whether
# the MQTT BROKER gets installed -- a separate condition, because
# multi_static_flow hardcodes mqtt:// and needs mosquitto even when MQP=amqp.
#
# It used to `sed -i 's/MQP=amqp/MQP=mqtt/' ~/.config/sr3/default.conf`, a
# file flow_autoconfig.sh never creates. With no `set -e` that failed silently,
# MQP stayed "amqp", every ${MQP}:// config kept talking AMQP, and the
# mqtt-labelled tests passed with no MQTT broker installed at all.

# Passwords come from whichever credentials file exists: flow_autoconfig.sh
# now writes ~/.config/sr3/credentials.conf, but don't assume it.
CRED_SRC=~/.config/sr3/credentials.conf
[ -f "${CRED_SRC}" ] || CRED_SRC=~/.config/sr3rs/credentials.conf
ADMIN_PASSWORD="`grep -e 'amqp://bunnymaster:.*@localhost' "${CRED_SRC}" 2>/dev/null | head -1 | sed 's+amqp:\/\/bunnymaster:++;s+@localhost.*$++'`"
OTHER_PASSWORD="`grep -e 'amqp://tsource:.*@localhost' "${CRED_SRC}" 2>/dev/null | head -1 | sed 's+amqp:\/\/tsource:++;s+@localhost.*$++'`"

# An empty password would otherwise be written verbatim, and mosquitto would
# then reject every connection with no hint as to why. Fail here instead.
if [ -z "${ADMIN_PASSWORD}" ] || [ -z "${OTHER_PASSWORD}" ]; then
    echo "FATAL: could not read broker passwords from ${CRED_SRC}"
    exit 1
fi

# sr3rs resolves credentials via get_user_config_dir() == ~/.config/sr3rs, NOT
# ~/.config/sr3. Writing mqtt entries only to ~/.config/sr3 means sr3rs cannot
# authenticate to mosquitto. Land them in both.
for DEST in ~/.config/sr3/credentials.conf ~/.config/sr3rs/credentials.conf; do
    [ -f "${DEST}" ] || continue
    if grep -q '^mqtt://' "${DEST}"; then
        echo "mqtt credentials already present in ${DEST}"
    else
        cat >> "${DEST}" << EOF
mqtt://bunnymaster:${ADMIN_PASSWORD}@localhost/
mqtt://tsource:${OTHER_PASSWORD}@localhost/
mqtt://tsub:${OTHER_PASSWORD}@localhost/
mqtt://tfeed:${OTHER_PASSWORD}@localhost/
mqtt://anonymous:${OTHER_PASSWORD}@localhost/
EOF
        echo "appended mqtt credentials to ${DEST}"
    fi
done

echo

check_wsl=$(ps --no-headers -o comm 1)

# Manage mosquitto

cat >/tmp/pwfile <<EOT
bunnymaster:${ADMIN_PASSWORD}
tsource:${OTHER_PASSWORD}
tsub:${OTHER_PASSWORD}
tfeed:${OTHER_PASSWORD}
EOT

sudo mv /tmp/pwfile /etc/mosquitto

# "Warning: File /etc/mosquitto/pwfile owner is not mosquitto. Future versions will refuse to load this file."
# "Warning: File /etc/mosquitto/pwfile group is not mosquitto. Future versions will refuse to load this file."
# "Warning: File /etc/mosquitto/pwfile has world readable permissions. Future versions will refuse to load this file."
sudo chown mosquitto:mosquitto /etc/mosquitto/pwfile
sudo chmod 0700 /etc/mosquitto/pwfile

sudo mosquitto_passwd -U /etc/mosquitto/pwfile

cat >/tmp/aclfile <<EOT
user bunnymaster
pattern readwrite #
user tfeed
pattern readwrite #
user tsource
pattern readwrite #
user tsub
pattern readwrite #
EOT
sudo mv /tmp/aclfile /etc/mosquitto

cat >/tmp/sarra.conf <<EOT
password_file /etc/mosquitto/pwfile
max_inflight_messages 1000
max_queued_messages 1000000
message_size_limit 500000
# persistence is false by default
# "If false, the data will be stored in memory only."
# i.e. data is lost when broker is restarted
persistence true
EOT
sudo mv /tmp/sarra.conf /etc/mosquitto/conf.d



# NB: `$(($check_wsl == "init" ))` is ARITHMETIC expansion, not a string
# comparison. It evaluates both operands as unset variables (0 == 0) and is
# therefore ALWAYS true, so `systemctl restart` was unreachable and only the
# `service` path ever ran. Same bug was fixed in flow_autoconfig.sh.
if [[ "$check_wsl" == "init" ]]; then
	sudo service mosquitto restart
else
	sudo systemctl restart mosquitto
fi
