# Local setup with Docker Postgres

`just dev-up` starts PostgreSQL only. Run the API and workers from the checkout, in separate terminals. For a containerized API and workers, use the [optional Compose example](#optional-fully-containerized-compose-example).

## Prerequisites

- Docker 20.10+
- Docker Compose 2.0+
- Go 1.27.4 and `just`
- Node.js + npm

## Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/open-sspm/open-sspm.git
cd open-sspm
```

### 2. Configure Environment Variables

```bash
cp .env.example .env
```

Check `DATABASE_URL` in `.env`. For a new installation, append the key **once** so the API and workers use the same value after a restart. Keep this file private.

```bash
printf '\nCONNECTOR_SECRET_KEY=%s\n' "$(openssl rand -base64 32)" >> .env
```

### 3. Start PostgreSQL

```bash
just dev-up
```

The local Postgres service listens on `localhost:5432`.

### 4. Build UI Assets

```bash
npm ci
just ui
```

### 5. Run Migrations

```bash
just migrate
```

### 6. Create the First Admin User

```bash
go run ./cmd/open-sspm admin users bootstrap-admin \
  --email admin@example.com
```

Enter your password at the prompt. If an admin exists, the command exits without creating another account.

### 7. Start Open-SSPM

Start the API and full sync worker in separate terminals.

```bash
just run
```

```bash
just worker
```

The API should respond with `ok` and the worker should stay running.

```bash
curl -fsS http://localhost:8080/healthz
```

Open `http://localhost:8080`, sign in and [configure a connector](/config/connectors/). Use **Connector health** to confirm the first successful sync.

Run `just worker discovery` for scheduled discovery when `SYNC_DISCOVERY_ENABLED=1`. Run `just worker event-inbox` if you use push events. See [worker choices](/run/) for tail collection and evaluation.

## Optional: Fully Containerized Compose Example

If you want to run the published container image in Docker Compose, create your own `compose.yaml`. The repository does not ship this file, but the following is a working starting point:

```yaml
services:
  db:
    image: postgres:17
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: opensspm
    ports:
      - "5432:5432"
    volumes:
      - db-data:/var/lib/postgresql/data

  api:
    image: ghcr.io/open-sspm/open-sspm:latest
    command: ["api"]
    depends_on:
      - db
    environment:
      DATABASE_URL: postgres://postgres:postgres@db:5432/opensspm?sslmode=disable
      CONNECTOR_SECRET_KEY: ${CONNECTOR_SECRET_KEY}
      AUTH_COOKIE_SECURE: "0"
    ports:
      - "8080:8080"

  worker-full:
    image: ghcr.io/open-sspm/open-sspm:latest
    command: ["worker", "--lane=full"]
    depends_on:
      - db
    environment:
      DATABASE_URL: postgres://postgres:postgres@db:5432/opensspm?sslmode=disable
      CONNECTOR_SECRET_KEY: ${CONNECTOR_SECRET_KEY}

  worker-lane-discovery:
    image: ghcr.io/open-sspm/open-sspm:latest
    command: ["worker", "--lane=discovery"]
    depends_on:
      - db
    environment:
      DATABASE_URL: postgres://postgres:postgres@db:5432/opensspm?sslmode=disable
      CONNECTOR_SECRET_KEY: ${CONNECTOR_SECRET_KEY}

  worker-lane-event-inbox:
    image: ghcr.io/open-sspm/open-sspm:latest
    command: ["worker", "--lane=event-inbox"]
    depends_on:
      - db
    environment:
      DATABASE_URL: postgres://postgres:postgres@db:5432/opensspm?sslmode=disable
      CONNECTOR_SECRET_KEY: ${CONNECTOR_SECRET_KEY}

volumes:
  db-data:
```

For that sample file:

```bash
docker compose run --rm api admin migrate
docker compose run --rm api admin users bootstrap-admin \
  --email admin@example.com
docker compose up -d
```

## Troubleshooting

### Postgres does not start

Check the local Docker service:

```bash
docker compose ps
docker compose logs db
```

### The UI loads without styles

Build the CSS bundle again:

```bash
just ui
```

### Syncs are not running

Make sure the background worker is running:

```bash
just worker
```

For discovery syncs, also run:

```bash
just worker discovery
```

For event inbox processing, also run:

```bash
just worker event-inbox
```
