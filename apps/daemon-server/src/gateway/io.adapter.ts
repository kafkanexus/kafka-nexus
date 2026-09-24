import type { INestApplicationContext } from "@nestjs/common";
import { IoAdapter } from "@nestjs/platform-socket.io";
import type { ServerOptions } from "socket.io";
import type { NexusConfig } from "../config/config";

/** Socket.IO server options driven by config: CORS allowlist and a conservative payload cap. */
export class NexusIoAdapter extends IoAdapter {
  constructor(
    app: INestApplicationContext,
    private readonly config: NexusConfig,
  ) {
    super(app);
  }

  override createIOServer(port: number, options?: ServerOptions) {
    return super.createIOServer(port, {
      ...options,
      cors: { origin: this.config.corsOrigins, credentials: true },
      maxHttpBufferSize: 64 * 1024, // client→server messages are small subscribe requests
    });
  }
}
