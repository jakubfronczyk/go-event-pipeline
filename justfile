# go-event-pipeline command recipes
# Run `just` (no args) to list all recipes

# Default recipe: list all available recipes
default:
    @just --list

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

# Open psql shell on producer DB
db-producer:
    docker exec -it gep-producer-db psql -U producer -d producer

# Open psql shell on consumer DB
db-consumer:
    docker exec -it gep-consumer-db psql -U consumer -d consumer
