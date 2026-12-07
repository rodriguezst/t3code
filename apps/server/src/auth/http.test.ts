import * as NodeServices from "@effect/platform-node/NodeServices";
import { EnvironmentHttpApi } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Crypto from "effect/Crypto";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Etag from "effect/unstable/http/Etag";
import * as HttpPlatform from "effect/unstable/http/HttpPlatform";
import * as HttpApiBuilder from "effect/unstable/httpapi/HttpApiBuilder";
import * as HttpApi from "effect/unstable/httpapi/HttpApi";
import * as HttpRouter from "effect/unstable/http/HttpRouter";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { SqlitePersistenceMemory } from "../persistence/Layers/Sqlite.ts";
import * as EnvironmentAuth from "./EnvironmentAuth.ts";
import * as ServerSecretStore from "./ServerSecretStore.ts";
import { authHttpApiLayer, environmentAuthenticatedAuthLayer } from "./http.ts";

const DEV_TOKEN = "reusable-dev-auth-token-that-is-long-enough";
class AuthTestApi extends HttpApi.make("environment").add(EnvironmentHttpApi.groups.auth) {}

const makeRoutesLayer = (overrides?: Partial<ServerConfig.ServerConfig["Service"]>) => {
  const configLayer = Layer.effect(
    ServerConfig.ServerConfig,
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      return {
        ...config,
        mode: "web",
        devUrl: new URL("http://127.0.0.1:5173"),
        devAuthToken: Redacted.make(DEV_TOKEN),
        ...overrides,
      } satisfies ServerConfig.ServerConfig["Service"];
    }),
  ).pipe(Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-auth-http-test-" })));

  const environmentAuthLayer = EnvironmentAuth.layer.pipe(
    Layer.provide(SqlitePersistenceMemory),
    Layer.provide(ServerSecretStore.layer),
    Layer.provide(ServerEnvironment.identityLayer),
    Layer.provide(configLayer),
  );
  return HttpApiBuilder.layer(AuthTestApi).pipe(
    Layer.provide(authHttpApiLayer),
    Layer.provide(environmentAuthenticatedAuthLayer),
    Layer.provideMerge(environmentAuthLayer),
    Layer.provide(configLayer),
    Layer.provideMerge(
      HttpPlatform.layer.pipe(
        Layer.provideMerge(NodeServices.layer),
        Layer.provideMerge(Etag.layerWeak),
      ),
    ),
    Layer.provide(NodeServices.layer),
  );
};
const routesLayer = makeRoutesLayer();

const makeRequestContext = Effect.gen(function* () {
  const crypto = yield* Crypto.Crypto;
  return Context.make(Crypto.Crypto, crypto).pipe(
    Context.add(ServerSecretStore.ServerSecretStore, {
      get: () => Effect.succeedNone,
      set: () => Effect.void,
      create: () => Effect.void,
      getOrCreateRandom: () => Effect.die("Not used by these routes."),
      remove: () => Effect.void,
    }),
  );
});

const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const postJson = (path: string, body: unknown, headers?: Readonly<Record<string, string>>) =>
  new Request(`http://127.0.0.1${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: encodeJson(body),
  });

it.effect("sets the selected browser session cookies through the HTTP route", () =>
  Effect.gen(function* () {
    const requestContext = yield* makeRequestContext;
    return yield* Effect.acquireUseRelease(
      Effect.sync(
        () =>
          [
            HttpRouter.toWebHandler(routesLayer, { disableLogger: true }),
            HttpRouter.toWebHandler(routesLayer, { disableLogger: true }),
          ] as const,
      ),
      ([environmentA, environmentB]) =>
        Effect.tryPromise(async () => {
          const devResponse = await environmentA.handler(
            postJson("/api/auth/browser-session", { credential: DEV_TOKEN }),
            requestContext,
          );
          expect(devResponse.status).toBe(200);
          const devCookies = devResponse.headers.getSetCookie();
          const devCookie = devCookies.find((cookie) => cookie.startsWith("t3_dev_session_"));
          expect(devCookie).toContain("HttpOnly");
          expect(devCookie).toContain(`=${DEV_TOKEN};`);
          expect(devCookies).toContainEqual(
            expect.stringMatching(/^t3_session_[^=]*=;.*Max-Age=0/),
          );
          const devCookieHeader = devCookie?.split(";", 1)[0] ?? "";
          const environmentBSession = await environmentB.handler(
            new Request("http://127.0.0.1/api/auth/session", {
              headers: { cookie: devCookieHeader },
            }),
            requestContext,
          );
          expect(environmentBSession.status).toBe(200);
          expect(await environmentBSession.json()).toMatchObject({ authenticated: true });

          const pairingResponse = await environmentA.handler(
            postJson(
              "/api/auth/pairing-token",
              { scopes: ["orchestration:read"] },
              { cookie: devCookieHeader },
            ),
            requestContext,
          );
          expect(pairingResponse.status).toBe(200);
          const pairing = (await pairingResponse.json()) as { credential: string };
          const restrictedResponse = await environmentA.handler(
            postJson("/api/auth/browser-session", { credential: pairing.credential }),
            requestContext,
          );
          expect(restrictedResponse.status).toBe(200);
          const restrictedCookies = restrictedResponse.headers.getSetCookie();
          expect(restrictedCookies).toHaveLength(1);
          expect(restrictedCookies[0]).toMatch(/^t3_session_/);
          expect(restrictedCookies[0]).not.toContain("t3_dev_session_");
        }),
      ([environmentA, environmentB]) =>
        Effect.promise(() => Promise.all([environmentA.dispose(), environmentB.dispose()])),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("bootstraps proxy-authenticated browsers and reuses their session without pairing", () =>
  Effect.gen(function* () {
    const requestContext = yield* makeRequestContext;
    return yield* Effect.acquireUseRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(makeRoutesLayer({ disablePairing: true }), { disableLogger: true }),
      ),
      (environment) =>
        Effect.tryPromise(async () => {
          const response = await environment.handler(
            new Request("http://127.0.0.1/api/auth/session"),
            requestContext,
          );
          expect(response.status).toBe(200);
          expect(await response.json()).toMatchObject({
            authenticated: true,
            auth: { policy: "unsafe-no-auth", bootstrapMethods: [] },
            scopes: expect.arrayContaining([
              "orchestration:operate",
              "terminal:operate",
              "access:write",
            ]),
          });
          expect(response.headers.get("cache-control")).toBe("no-store");
          const cookie = response.headers.getSetCookie()[0];
          expect(cookie).toContain("HttpOnly");
          expect(cookie).toContain("SameSite=Lax");
          const headers = { cookie: cookie!.split(";", 1)[0]! };
          const reused = await environment.handler(
            new Request("http://127.0.0.1/api/auth/session", { headers }),
            requestContext,
          );
          expect(await reused.json()).toMatchObject({ authenticated: true });
          expect(reused.headers.getSetCookie()).toEqual([]);
          // Expired or revoked cookies recover without re-entering pairing.
          const repaired = await environment.handler(
            new Request("http://127.0.0.1/api/auth/session", {
              headers: { cookie: `${cookie!.split("=", 1)[0]}=stale` },
            }),
            requestContext,
          );
          expect(await repaired.json()).toMatchObject({ authenticated: true });
          expect(repaired.headers.getSetCookie()).toHaveLength(1);
          expect(repaired.headers.get("cache-control")).toBe("no-store");
          const ticket = await environment.handler(
            postJson("/api/auth/websocket-ticket", {}, headers),
            requestContext,
          );
          expect(ticket.status).toBe(200);
          expect(await ticket.json()).toMatchObject({ ticket: expect.any(String) });
          // Protected endpoints still require the cookie, even in pairing-free mode.
          const unpairedTicket = await environment.handler(
            postJson("/api/auth/websocket-ticket", {}),
            requestContext,
          );
          expect(unpairedTicket.status).toBe(401);
        }),
      (environment) => Effect.promise(() => environment.dispose()),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

for (const overrides of [
  { disablePairing: false },
  { mode: "desktop" as const, disablePairing: true },
]) {
  it.effect(
    `requires pairing when proxy bootstrap is unavailable (${overrides.mode ?? "web"})`,
    () =>
      Effect.gen(function* () {
        const requestContext = yield* makeRequestContext;
        return yield* Effect.acquireUseRelease(
          Effect.sync(() =>
            HttpRouter.toWebHandler(makeRoutesLayer(overrides), { disableLogger: true }),
          ),
          (environment) =>
            Effect.tryPromise(async () => {
              const response = await environment.handler(
                new Request("http://127.0.0.1/api/auth/session"),
                requestContext,
              );
              expect(await response.json()).toMatchObject({ authenticated: false });
              expect(response.headers.getSetCookie()).toEqual([]);
            }),
          (environment) => Effect.promise(() => environment.dispose()),
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );
}
