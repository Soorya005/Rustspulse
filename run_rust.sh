#!/usr/bin/env bash
# =============================================================================
# CryptoPulse — Production Pipeline Runner (Rust, fully containerized)
#
# Runs: producer (Coinbase WS + FX) -> Kafka -> consumer -> ClickHouse
#       -> anomaly detector + dashboard API (axum on port 8502)
#
# Usage:
#   ./run_rust.sh
#
# Environment overrides (optional):
#   ALERT_WEBHOOK_URL=...   dispatch anomaly alerts to Discord/Telegram/Slack/generic
#   RUST_LOG=info|debug
# =============================================================================

set -euo pipefail

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

COMPOSE=(docker compose -f docker-compose.rust.yml)

cleanup() {
    echo -e "\n${YELLOW}Shutting down Rust pipeline containers...${NC}"
    "${COMPOSE[@]}" down
    echo -e "${GREEN}All containers stopped.${NC}"
    exit 0
}
trap cleanup SIGINT SIGTERM

echo -e "${GREEN}"
echo "=============================================="
echo "  CryptoPulse Production Pipeline (Rust)"
echo "  Producer -> Kafka -> Consumer -> ClickHouse"
echo "  Anomaly Detector + axum API/Dashboard"
echo "  Data: ${CYAN}Real-time Crypto (Coinbase)${GREEN}"
echo "  Dashboard: ${CYAN}http://localhost:8502${GREEN}"
echo "=============================================="
echo -e "${NC}"

echo -e "${YELLOW}Starting infrastructure (Kafka + ClickHouse)...${NC}"
"${COMPOSE[@]}" up -d kafka clickhouse

echo -e "${YELLOW}Waiting for Kafka to be ready...${NC}"
until docker exec rust-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do
    sleep 2
done
echo -e "${GREEN}Kafka is ready.${NC}"

echo -e "${YELLOW}Waiting for ClickHouse to be ready...${NC}"
until docker exec rust-clickhouse clickhouse-client --query "SELECT 1" >/dev/null 2>&1; do
    sleep 2
done
echo -e "${GREEN}ClickHouse is ready.${NC}"

echo -e "${YELLOW}Ensuring Kafka topic exists...${NC}"
docker exec rust-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --topic stock-ticks --partitions 1 --replication-factor 1 --if-not-exists >/dev/null 2>&1 || true
echo -e "${GREEN}Kafka topic ready.${NC}"

echo -e "${YELLOW}Ensuring ClickHouse tables exist...${NC}"
docker exec -i rust-clickhouse clickhouse-client -n < clickhouse/init.sql
echo -e "${GREEN}ClickHouse tables ready.${NC}\n"

echo -e "${YELLOW}Press Ctrl+C to stop all services${NC}\n"
"${COMPOSE[@]}" up --build
