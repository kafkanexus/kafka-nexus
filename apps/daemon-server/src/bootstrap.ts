import { existsSync } from "node:fs";
import { join, resolve } from "node:path";
import { NestFactory } from "@nestjs/core";
import type { NestExpressApplication } from "@nestjs/platform-express";
import type { NextFunction, Request, Response } from "express";
import type { INestApplication } from "@nestjs/common";
import { AppModule, type AppModuleOptions } from "./app.module";
import { ApiExceptionFilter } from "./common/api-exception.filter";
import { NexusIoAdapter } from "./gateway/io.adapter";

/** Builds the fully configured app (used by main.ts and by tests). Does not listen. */
export async function createApp(options: AppModuleOptions & { quiet?: boolean }): Promise<INestApplication> {
  const webDir = options.config.webDir ? resolve(options.config.webDir) : undefined;

  if (webDir && !existsSync(join(webDir, "index.html"))) {
    throw new Error(`NEXUS_WEB_DIR "${webDir}" does not contain an index.html (was the web UI built?)`);
  }

  const app = await NestFactory.create<NestExpressApplication>(AppModule.forRoot(options), {
    logger: options.quiet ? false : ["log", "warn", "error"],
  });

  app.setGlobalPrefix("api", { exclude: ["metrics"] });
  app.useGlobalFilters(new ApiExceptionFilter());
  app.enableCors({
    origin: options.config.corsOrigins,
    methods: ["GET", "PATCH", "OPTIONS"],
    credentials: true,
  });

  if (webDir) serveWebUi(app, webDir);

  app.useWebSocketAdapter(new NexusIoAdapter(app, options.config));
  app.enableShutdownHooks();

  return app;
}

/**
 * Serves the built dashboard from the daemon so one process/port hosts UI and API. Static files are
 * public (the UI itself prompts for the API token); everything under /api and /socket.io stays with
 * the API. Unknown GET paths fall back to index.html for client-side routing.
 */
function serveWebUi(app: NestExpressApplication, webDir: string): void {
  app.useStaticAssets(webDir, {
    index: false,
    maxAge: "1h",
    setHeaders: (res) => res.setHeader("X-Content-Type-Options", "nosniff"),
  });
  app.use((req: Request, res: Response, next: NextFunction) => {
    const isApi =
      req.path === "/api" ||
      req.path.startsWith("/api/") ||
      req.path.startsWith("/socket.io") ||
      req.path === "/metrics";

    // Only browsers navigating (explicit text/html) get the app shell; `Accept: */*` clients (curl, fetch,
    // Prometheus) must never be served HTML in place of an API answer or a 404.
    const wantsHtml = (req.headers.accept ?? "").includes("text/html");

    if (req.method !== "GET" || isApi || !wantsHtml) return next();

    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("X-Frame-Options", "DENY");
    res.setHeader("Referrer-Policy", "same-origin");
    res.setHeader("Cache-Control", "no-cache");
    // Resolved against `root`: given an absolute path, sendFile refuses any dot segment in it, so an install under
    // ~/.nvm or ~/.local answered every page load with a 500.
    res.sendFile("index.html", { root: webDir });
  });
}
