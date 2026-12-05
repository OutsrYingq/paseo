export type WorkerBridgeTarget = Readonly<{
  url: string;
  podUid: string;
  tlsServerName: string;
  workerCaFile: string;
  clientCertFile: string;
  clientKeyFile: string;
}>;

export type LogicalHostConfig = Readonly<{
  scope: string;
  serverId: string;
  hostname: string;
}>;
