# go-event-pipeline command recipes
# Run `just` (no args) to list all recipes

set dotenv-load := true

# Default recipe: list all available recipes
default:
    @just --list

# ---- Infrastructure ----

# Start all infrastructure (Postgres, NATS later)
up:
    docker compose up -d

# Stop all infrastructure (preserves volumes)
down:
    docker compose down

# Stop and delete all data (destroys DB volumes!)
nuke:
    docker compose down -v

# Show running containers
ps:
    docker compose ps

# Tail logs from all services
logs:
    docker compose logs -f

# ---- Database shells ----

# Open psql shell on producer DB
db-producer:
    docker exec -it gep-producer-db psql -U producer -d producer

# Open psql shell on consumer DB
db-consumer:
    docker exec -it gep-consumer-db psql -U consumer -d consumer

# ---- Producer migrations ----

# Apply all pending producer migrations
migrate-producer-up:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" up

# Roll back the last producer migration
migrate-producer-down:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" down 1

# Show producer migration status
migrate-producer-status:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" version

# ---- Consumer migrations ----

# Apply all pending consumer migrations
migrate-consumer-up:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" up

# Roll back the last consumer migration
migrate-consumer-down:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" down 1

# Show consumer migration status
migrate-consumer-status:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" version
