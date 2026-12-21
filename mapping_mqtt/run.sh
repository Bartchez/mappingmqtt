#!/usr/bin/with-contenv bashio
set -e

bashio::log.info "Uruchamianie MappingMQTT v1.0.1..."

mkdir -p /data/mapping_mqtt
export DATA_DIR="/data/mapping_mqtt"

INGRESS_PATH=$(bashio::addon.ingress_url 2>/dev/null || echo "")
export INGRESS_PATH

bashio::log.info "Ingress URL: ${INGRESS_PATH}"

cd /app
exec python3 -m uvicorn main:app --host 0.0.0.0 --port 8098 --proxy-headers --forwarded-allow-ips "*" --log-level info
