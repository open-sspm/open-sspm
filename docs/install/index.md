# Installation

For a local evaluation, run the API and workers on your machine. For a cluster, use the Helm chart and supply a database.

| Method | What runs where | What you need |
| --- | --- | --- |
| [Local setup with Docker Postgres](/install/docker) | Postgres in Docker, Open-SSPM on the host | Docker Compose, Go 1.27.5, Node.js 26, npm 12.2.3 and `just` |
| [Kubernetes with Helm](/install/kubernetes) | API and workers in the cluster | Kubernetes, Helm, `kubectl` and a separate Postgres instance |

## Prerequisites

Both methods use [PostgreSQL 15 or later](/config/database). The local Compose service supplies it. Before saving connector credentials, configure the same encryption key for the API and all workers.

### Generate a Connector Secret Key

Before configuring any connectors, generate a secret key:

```bash
openssl rand -base64 32
```

Save this value. You will need it for the `CONNECTOR_SECRET_KEY` environment variable or an equivalent secret file/secret manager entry.

::: warning Important
If you lose this key, you will need to re-enter all stored connector credentials. Store it securely.
:::

## After installation

1. Run migrations and create the [first admin](/config/authentication).
2. Start the [API and full sync worker](/run/).
3. [Configure a connector](/config/connectors/), enable sync and check the first run in **Connector health**.
