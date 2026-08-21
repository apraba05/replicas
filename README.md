# Warm-Pool Scheduler for Isolated Coding-Agent Runners

Kubernetes pod lifecycle management with a Redis-backed state machine (warm/assigned/draining), pool replenishment, and attribution logging.

**Live demo:** https://replicas.ashanpraba.com

The demo runs entirely in the browser against seeded data — no API keys,
no accounts, and no external services required.

## Stack

- Go
- Kubernetes (kind)
- client-go
- Redis
- Helm
- Python
- GitHub API

## How it works

- Spin up a local kind cluster and a Helm-templated 'warm pod' (git + python + stub MCP process) with a small fixed pool size N.
- Write a Go control-plane service using client-go that tracks each pod's state in Redis (warm/assigned/draining) and exposes POST /session.
- On /session: atomically pop a warm pod ID from Redis, kubectl-exec a Python script inside it that clones a demo repo, makes a one-line edit, commits, and opens a PR via the GitHub API.
- Immediately trigger creation of a replacement pod so pool size stays constant — log wall-clock time from request to PR-opened to show the warm-start advantage.
- Write an attribution record (user, harness label, model label, duration) into a Redis hash per session and dump it as a table at the end for the camera.

## Running locally

```bash
cd src
bash run.sh
```

Then open the printed URL. A prebuilt static version of the UI lives in
`src/web/` and can be opened directly with no server.
