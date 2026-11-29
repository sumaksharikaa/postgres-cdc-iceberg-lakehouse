#!/bin/bash
# Allow logical replication connections (CDC) from other containers and the host.
set -e
echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
