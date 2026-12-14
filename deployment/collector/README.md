# Guangdong 2.1 cloud service

This deployment adds a separate service on the same Linux host as Ascend Replay.
The original collector code and production collection configuration are unchanged.
The bundle contains the Python backend, tests, example configuration, API documentation,
deployment files, and a hash manifest. Production credentials, historical outputs,
virtual environments, and the production collection configuration are excluded.

Build on Windows using an existing Python interpreter:

```powershell
python deployment/collector/build.py --simulator-root /path/to/ascend-replay --output guangdong-collector.tar.gz
```

Upload the archive, verify its SHA-256, and execute its `install.sh` with
the archive path, expected hash, and the simulator session ID. The initial-install
script refuses to overwrite an existing collector service.

Runtime locations:

- Source releases: `/opt/guangdong-collector/releases/<hash>`
- Active source: `/opt/guangdong-collector/current`
- Python environment: `/opt/guangdong-collector/venv`
- Service environment: `/etc/guangdong-collector.env`
- Generated connection, history, adaptive state, and outputs: `/var/lib/guangdong-collector`
- Service: `guangdong-collector.service`
- Internal API: `http://127.0.0.1:8000/api/v1/resources/snapshot/latest`
- Public API: `https://collector.example.org/collector/api/v1/resources/snapshot/latest`
- Public interactive API documentation: `https://collector.example.org/collector/docs`

Public routes inherit the existing Nginx Basic authentication. The internal API and
native Exporter ports remain bound to loopback. Use one worker. All consumers of
this collector instance share the session configured by `SIMULATOR_SESSION_ID`.
Resource writes use the simulator's `/api/v1/sessions/<id>/...` API.
Collector results appear after the next successful applicable sampling cycle.
Check `snapshot_time`, `age_seconds`, and `refresh_status.last_error` for freshness.

The simulation dashboard includes a start button for a complete new test round.
It rewinds the configured simulation session to its first frame at 1x speed and
creates a fresh 2.1 snapshot service with separate rolling history, adaptive state,
and per-cycle output directories. Existing allocations and nonzero usage reports
must be released before rewinding. During the test the public latest-snapshot API
serves this new round. Stop, timeout, or the end of history pauses the test playback,
archives all complete per-cycle messages and raw captures, and resumes the normal
continuous collector. Archived tests are separate from the 2,000-batch retention.

Test endpoints under `/collector/api/v1/simulation-tests`: GET lists progress and
recent tests; POST starts with `sessionId` and `durationSeconds` (10-1800 seconds);
POST `/{id}/stop` finishes early; GET `/{id}/archive` downloads the full tar.gz.
Unfinished rounds are marked interrupted and archived after service restarts.
Pod exec uses a separate Kubernetes ApiClient per request in the deployment
process, because Kubernetes 22.6 temporarily changes the request transport during
exec. This prevents concurrent Pod listing and exec collection from interfering.

The supervisor checks the simulator connection every ten seconds. It recreates
native Exporter bindings after simulator restarts, retains the original binding
addresses where possible, and restarts the API if generated connection addresses
change. It does not create or switch simulation sessions automatically.
Kubernetes Watch, historical ICMP, and node-to-node TCP probes are disabled by the
simulator integration generator. The deployed ASGI wrapper injects the original
`run.run` complete pipeline through the snapshot service's supported `runner`
parameter, while reusing its original routes, validation, history, and adaptive
sampling intervals. Every cycle refreshes both Kubernetes reservations and metrics.
This avoids waiting for a Watch event or the 300-second full calibration before
CPU and memory reservations change. The selective pipeline source remains bundled
and unchanged, but is not used for this two-node simulation deployment.
The newest 2,000 completed batch directories are retained, with cleanup every ten
minutes. Rolling process history is stored separately.

Operations:

```bash
systemctl status guangdong-collector
journalctl -u guangdong-collector -n 100 --no-pager
systemctl restart guangdong-collector
```

To change the target session, stop this collector, update its environment, and
use a fresh state directory for that session to keep histories separate.

Rollback: stop and disable `guangdong-collector`, restore the Nginx configuration
from `/etc/nginx/sites-available/ascend-replay.conf.before-collector-<hash>`, run
`nginx -t`, and reload Nginx. This leaves the simulation service running and retains
collector source and state for inspection.
