---
layout: home
title: Open-SSPM guides
description: Install Open-SSPM, connect your providers and review who has access to apps and credentials.
---

<script setup>
import { withBase } from 'vitepress'
</script>

# Open-SSPM guides

Find who can access an app, which credentials need attention and when each provider last synced.

<a class="guide-action" :href="withBase('/install/')">Install Open-SSPM</a>

## Quick start

- [Local setup with Docker Postgres](/install/docker) starts the database in Docker. Run the API and worker on your machine.
- [Kubernetes with Helm](/install/kubernetes) deploys the API and workers to a cluster with an existing Postgres database.

## Live demo

Try Open-SSPM without installing at [demo.opensspm.com](https://demo.opensspm.com) using `admin@admin.com` / `admin`. The demo resets daily.

## After installation

- [Connect a provider](/config/connectors/) and run the first sync.
- [Trace access across accounts](/architecture/identity-graph) with the identity graph.
- [Check sync coverage](/run/real-time-synchronization) and choose which workers to run.
- [Look up a setting](/config/environment-variables) or [troubleshoot a sync](/run/#troubleshooting).
