import { readFileSync, writeFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { writeCollectorConfig } from './integration-config.mjs';

const sessionId = process.env.SIMULATOR_SESSION_ID;
const baseUrl = process.env.SIMULATOR_BASE_URL ?? 'http://127.0.0.1:8765';
const directory = process.env.COLLECTOR_CONNECTION_DIR;
const exampleConfig = process.env.COLLECTOR_EXAMPLE_CONFIG;
if (!sessionId || !directory || !exampleConfig) throw new Error('Missing collector connection environment');
const request = async (path, body) => {
  const response = await fetch(`${baseUrl}${path}`, {
    method: body === undefined ? 'GET' : 'POST',
    headers: body === undefined ? {} : { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(10000),
  });
  if (!response.ok) throw new Error(`Simulator request failed: ${response.status} ${path}`);
  return response.json();
};
const root = `/api/upstream/${encodeURIComponent(sessionId)}`;
const connectionPath = join(directory, 'connection.json');
const previous = existsSync(connectionPath) ? JSON.parse(readFileSync(connectionPath, 'utf8')) : null;
const manifest = await request(`${root}/manifest`);
let binding = await request(`${root}/binding`);
if (!binding) {
  const hosts = previous?.sessionId === sessionId ? previous.binding.nodes.map((node) => node.host) : undefined;
  binding = await request(`${root}/binding`, hosts ? { hosts } : {});
}
let changed = previous?.sessionId !== sessionId || previous?.baseUrl !== baseUrl ||
  JSON.stringify(previous?.binding) !== JSON.stringify(binding) ||
  !existsSync(join(directory, 'collection-config.simulator.json')) ||
  !existsSync(join(directory, 'kubeconfig.simulator.json'));
if (changed) writeCollectorConfig({ manifest, binding, exampleConfig, directory, baseUrl, sessionId });
const configPath = join(directory, 'collection-config.simulator.json');
const config = JSON.parse(readFileSync(configPath, 'utf8'));
if (config.adaptive_sensing.selective_collection_enabled !== false) {
  config.adaptive_sensing.selective_collection_enabled = false;
  writeFileSync(configPath, JSON.stringify(config, null, 2) + '\n');
  changed = true;
}
console.log(JSON.stringify({ changed, sessionId, nodes: binding.nodes.length }));
