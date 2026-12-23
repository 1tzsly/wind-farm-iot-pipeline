#!/bin/sh
# Writes the broker configuration from environment variables, then starts Mosquitto.
set -eu
cd /mosquitto/data

cat > mosquitto.conf <<CONF
listener 1883
persistence true
persistence_location /mosquitto/data/
max_queued_messages 100000
autosave_interval 1
autosave_on_changes true
CONF

if [ "${MQTT_ANONYMOUS:-false}" = "true" ]; then
  echo "allow_anonymous true" >> mosquitto.conf
else
  rm -f passwd
  touch passwd
  mosquitto_passwd -b passwd turbine "$MQTT_TURBINE_PASSWORD"
  mosquitto_passwd -b passwd ingest "$MQTT_INGEST_PASSWORD"
  cat > acl <<ACL
# turbines can only publish readings (and keep the simulator clock)
user turbine
topic write wind/turbine/data/#
topic readwrite wind/sim/clock
# node 1 can only read readings (and the broker status, for the health check)
user ingest
topic read wind/turbine/data/#
topic read \$SYS/#
ACL
  cat >> mosquitto.conf <<CONF
allow_anonymous false
password_file /mosquitto/data/passwd
acl_file /mosquitto/data/acl
CONF
  chmod 0700 passwd acl
fi

chown -R mosquitto:mosquitto /mosquitto/data
exec mosquitto -c /mosquitto/data/mosquitto.conf
