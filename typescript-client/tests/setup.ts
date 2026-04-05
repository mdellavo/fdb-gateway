/**
 * Shared test setup: spin up the fdb-gateway stack via docker-compose and
 * expose a gateway address for all tests.
 *
 * Docker images must be pre-built:
 *   docker compose build
 *
 * Then run:
 *   npm test
 */

import * as net from "net";
import * as path from "path";
import type { StartedDockerComposeEnvironment } from "testcontainers";
import { DockerComposeEnvironment, Wait } from "testcontainers";

const REPO_ROOT = path.resolve(__dirname, "../../");
const GATEWAY_PORT = 50051;

let started: StartedDockerComposeEnvironment | undefined;
let cachedAddress = "";

export async function getGatewayAddress(): Promise<string> {
  if (cachedAddress) return cachedAddress;

  started = await new DockerComposeEnvironment(REPO_ROOT, "docker-compose.yml")
    .withWaitStrategy("gateway", Wait.forHealthCheck())
    .up(["fdb", "fdb-init", "gateway"]);

  const container = started.getContainer("fdb-gateway-gateway-1");
  const host = container.getHost();
  const port = container.getMappedPort(GATEWAY_PORT);

  await waitForPort(host, port, 60_000);

  cachedAddress = `${host}:${port}`;
  return cachedAddress;
}

export async function teardownCompose(): Promise<void> {
  await started?.down({ removeVolumes: true });
  started = undefined;
  cachedAddress = "";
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
