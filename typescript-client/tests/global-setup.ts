/**
 * Jest globalSetup: starts the fdb-gateway docker-compose stack once before
 * all test suites and writes the gateway address to process.env.
 *
 * Requires pre-built images:  docker compose build
 */

import * as net from "net";
import * as path from "path";
import type { StartedDockerComposeEnvironment } from "testcontainers";
import { DockerComposeEnvironment, Wait } from "testcontainers";

const REPO_ROOT = path.resolve(__dirname, "../../");
const GATEWAY_PORT = 50051;

declare global {
  // Shared between globalSetup and globalTeardown (same process context).

  var __DOCKER_ENV__: StartedDockerComposeEnvironment | undefined;
}

export default async function globalSetup(): Promise<void> {
  // If GATEWAY_ADDRESS is already set (e.g. running against an existing stack),
  // skip Docker startup entirely.
  if (process.env.GATEWAY_ADDRESS) {
    console.log(`\n[globalSetup] Using existing gateway at ${process.env.GATEWAY_ADDRESS}`);
    return;
  }

  const started = await new DockerComposeEnvironment(REPO_ROOT, "docker-compose.yml")
    .withWaitStrategy("gateway-1", Wait.forListeningPorts())
    .withStartupTimeout(120_000)
    .up(["fdb", "fdb-init", "gateway"]);

  global.__DOCKER_ENV__ = started;

  const container = started.getContainer("gateway-1");
  const host = container.getHost();
  const port = container.getMappedPort(GATEWAY_PORT);

  await waitForPort(host, port, 60_000);

  // Make the address available to all test files via process.env.
  process.env.GATEWAY_ADDRESS = `${host}:${port}`;
  console.log(`\n[globalSetup] Gateway ready at ${host}:${port}`);

  // Expose the FDB container name so tests that need to run fdbcli commands
  // (e.g. tenant creation) can use `docker exec <name>` rather than
  // `docker compose exec fdb`, which only works when the default compose
  // project is running.
  // Use the container ID (not the short name) so `docker exec` can find it
  // regardless of which project name testcontainers chose.
  const fdbContainer = started.getContainer("fdb-1");
  process.env.FDB_CONTAINER_ID = fdbContainer.getId();
}

function waitForPort(host: string, port: number, timeoutMs: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + timeoutMs;
    const attempt = (): void => {
      const sock = net.createConnection({ host, port });
      sock.once("connect", () => {
        sock.destroy();
        resolve();
      });
      sock.once("error", () => {
        sock.destroy();
        if (Date.now() > deadline) {
          reject(new Error(`Port ${host}:${port} not ready after ${timeoutMs}ms`));
        } else {
          setTimeout(attempt, 500);
        }
      });
    };
    attempt();
  });
}
