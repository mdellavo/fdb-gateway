import type { StartedDockerComposeEnvironment } from "testcontainers";

declare global {
  var __DOCKER_ENV__: StartedDockerComposeEnvironment | undefined;
}

export default async function globalTeardown(): Promise<void> {
  await global.__DOCKER_ENV__?.down({ removeVolumes: true });
  global.__DOCKER_ENV__ = undefined;
}
