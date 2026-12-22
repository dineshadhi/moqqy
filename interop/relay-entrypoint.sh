#!/bin/sh
# Starts `moqqy relay` the way the interop runner expects: on MOQT_PORT, with
# the certificate and key it mounts at /certs.
set -e
exec moqqy relay --listen "0.0.0.0:${MOQT_PORT:-4443}" \
    --cert "${MOQT_CERT:-/certs/cert.pem}" --key "${MOQT_KEY:-/certs/priv.key}" "$@"
