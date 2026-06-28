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

# ---- Run ----

# Run the producer service
run-producer:
    go run ./cmd/producer

# Run the consumer service
run-consumer:
    go run ./cmd/consumer

# Build the producer binary into bin/
build-producer:
    go build -o bin/producer ./cmd/producer

# ---- Database shells ----

# Open psql shell on producer DB
db-producer:
    docker exec -it gep-producer-db psql -U producer -d producer

# Open psql shell on consumer DB
db-consumer:
    docker exec -it gep-consumer-db psql -U consumer -d consumer

# ---- Producer migrations ----

# Create new producer migration files (usage: just migrate-producer-new NAME)
migrate-producer-new name:
    migrate create -ext sql -dir migrations/producer -seq {{name}}

# Apply all pending producer migrations
migrate-producer-up:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" up

# Roll back the last producer migration
migrate-producer-down:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" down 1

# Show producer migration status
migrate-producer-status:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" version

# Force producer migrations to a specific version (usage: just migrate-producer-force VERSION)
migrate-producer-force version:
    migrate -path migrations/producer -database "$PRODUCER_DB_URL" force {{version}}

# ---- Consumer migrations ----

# Create new consumer migration files (usage: just migrate-consumer-new NAME)
migrate-consumer-new name:
    migrate create -ext sql -dir migrations/consumer -seq {{name}}

# Apply all pending consumer migrations
migrate-consumer-up:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" up

# Roll back the last consumer migration
migrate-consumer-down:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" down 1

# Show consumer migration status
migrate-consumer-status:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" version

# Force consumer migrations to a specific version (usage: just migrate-consumer-force VERSION)
migrate-consumer-force version:
    migrate -path migrations/consumer -database "$CONSUMER_DB_URL" force {{version}}
    
# Run all tests
test:
    go test ./...
