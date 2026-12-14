#!/usr/bin/env bash
set -euo pipefail

archive=$1
expected_hash=$2
session_id=$3
root=/opt/guangdong-collector
release="$root/releases/${expected_hash:0:12}"
nginx_config=/etc/nginx/sites-available/ascend-replay.conf
backup="${nginx_config}.before-collector-${expected_hash:0:12}"

printf '%s  %s\n' "$expected_hash" "$archive" | sha256sum -c -
test -f /opt/ascend-replay/app/integration-config.mjs
test -f "$nginx_config"
test ! -e "$root/current" || { echo 'An existing collector installation needs a reviewed upgrade' >&2; exit 1; }
test ! -e /etc/systemd/system/guangdong-collector.service
test ! -e /etc/guangdong-collector.env
if ss -lntH | awk '{print $4}' | grep -Eq '(^|:)8000$'; then
    echo 'Port 8000 is already occupied' >&2; exit 1
fi
python3 - "$archive" <<'PY'
import sys,tarfile
from pathlib import PurePosixPath
with tarfile.open(sys.argv[1]) as bundle:
    for entry in bundle:
        name=PurePosixPath(entry.name)
        assert not name.is_absolute() and '..' not in name.parts and entry.isfile(), entry.name
PY
install -d -m 0755 "$release"
tar -xzf "$archive" --no-same-owner -C "$release"
python3 - "$release" <<'PY'
import hashlib,json,sys
from pathlib import Path
root=Path(sys.argv[1])
manifest=json.loads((root/'bundle-manifest.json').read_text())
for name,digest in manifest['files'].items():
    assert hashlib.sha256((root/name).read_bytes()).hexdigest()==digest,name
print('Bundle source hashes verified:',len(manifest['files']))
PY
chmod -R a+rX "$release"
python3 -m venv "$root/venv"
"$root/venv/bin/python" -m pip --isolated install --index-url https://mirrors.aliyun.com/pypi/simple --disable-pip-version-check --retries 1 --timeout 30 -r "$release/backend/requirements.txt"
"$root/venv/bin/python" -m pip check
"$root/venv/bin/python" -m pip freeze >"$release/requirements.installed.txt"
ln -s "$release" "$root/current"
umask 077
cat >/etc/guangdong-collector.env <<ENV
SIMULATOR_BASE_URL=http://127.0.0.1:8765
SIMULATOR_SESSION_ID=$session_id
COLLECTOR_CONNECTION_DIR=/var/lib/guangdong-collector/connection
COLLECTOR_EXAMPLE_CONFIG=$root/current/backend/collection-config.example.json
COLLECTOR_PORT=8000
COLLECTOR_RETAIN_BATCHES=2000
RESOURCE_COLLECTION_CONFIG=/var/lib/guangdong-collector/connection/collection-config.simulator.json
RESOURCE_OUTPUT_DIR=/var/lib/guangdong-collector/outputs
RESOURCE_HISTORY_FILE=/var/lib/guangdong-collector/runtime/process-history.json
RESOURCE_RAW_OUTPUT=/var/lib/guangdong-collector/outputs/SensedResourceState.json
RESOURCE_ADAPTIVE_STATE_FILE=/var/lib/guangdong-collector/runtime/adaptive-sensing-state.json
NO_PROXY=127.0.0.0/8,localhost
no_proxy=127.0.0.0/8,localhost
ENV
install -m 0644 "$release/deployment/collector/guangdong-collector.service" /etc/systemd/system/guangdong-collector.service
systemctl daemon-reload
systemctl enable --now guangdong-collector.service

ready=0
for attempt in $(seq 1 60); do
    if curl -fsS http://127.0.0.1:8000/api/v1/resources/snapshot/latest -o /tmp/guangdong-collector-ready.json; then
        ready=1; break
    fi
    sleep 2
done
if test "$ready" -ne 1; then
    journalctl -u guangdong-collector.service -n 60 --no-pager
    systemctl stop guangdong-collector.service
    echo 'Collector did not produce a successful snapshot; public routing was not changed' >&2
    exit 1
fi
python3 - <<'PY'
import json
p=json.load(open('/tmp/guangdong-collector-ready.json'))
assert p['refresh_status']['last_error'] is None,p['refresh_status']
assert len(p['resource_state']['payload']['nodes'])==2
print('Initial collector snapshot verified:',p['snapshot_id'])
PY
cp --preserve=mode "$nginx_config" "$backup"
python3 - "$nginx_config" <<'PY'
import sys
from pathlib import Path
p=Path(sys.argv[1]); text=p.read_text()
assert '/collector/' not in text,'Collector route already exists'
anchor='    location = / { return 302 /simulate; }'
assert text.count(anchor)==1,'Unexpected Nginx configuration layout'
routes='''

    # Guangdong 2.1; inherits the server's HTTPS and Basic authentication.
    location = /collector { return 301 /collector/; }
    location = /collector/ { return 302 /collector/docs; }
    location ^~ /collector/ {
        proxy_pass http://127.0.0.1:8000/;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header Authorization '';
        proxy_set_header Connection '';
        proxy_read_timeout 30s;
    }
'''
p.write_text(text.replace(anchor,anchor+routes))
PY
if ! nginx -t; then
    cp --preserve=mode "$backup" "$nginx_config"
    echo 'Nginx validation failed; previous configuration restored' >&2
    exit 1
fi
systemctl reload nginx
systemctl is-active guangdong-collector.service ascend-replay.service nginx.service
echo "Release installed: $release"
