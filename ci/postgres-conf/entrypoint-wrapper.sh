#!/bin/sh
set -euo pipefail

PG_CERT_DIR="/etc/postgresql"
mkdir -p "$PG_CERT_DIR"
SERVER_KEY="$PG_CERT_DIR/server.key"
SERVER_CRT="$PG_CERT_DIR/server.crt"

# Generate self-signed cert if key doesn't exist
if [ -d /run/db-tls ]; then
    cp /run/db-tls/00-setup-ssl-user.sh /docker-entrypoint-initdb.d/
    chmod 644 /docker-entrypoint-initdb.d/00-setup-ssl-user.sh
    cp /run/db-tls/server.key "$SERVER_KEY"
    cp /run/db-tls/server.crt "$SERVER_CRT"
elif [ ! -f "$SERVER_KEY" ]; then
    if ! command -v openssl >/dev/null 2>&1; then
        apk add --no-cache openssl
    fi
    echo "Generating self-signed SSL certificate..."
    # Generate a key and self-signed certificate valid for 365 days
    openssl req -new -newkey rsa:2048 -days 365 -nodes -x509 \
        -subj "/C=US/ST=CA/L=SanFrancisco/O=RisingWave/CN=localhost" \
        -keyout "$SERVER_KEY" -out "$SERVER_CRT"
fi

# Set correct permissions and ownership
chmod 600 "$SERVER_KEY"
chown postgres:postgres "$SERVER_KEY"
# Ensure the cert is also owned by postgres (though readable by all is default 644)
chown postgres:postgres "$SERVER_CRT"

# Execute the original entrypoint
exec /usr/local/bin/docker-entrypoint.sh "$@"
