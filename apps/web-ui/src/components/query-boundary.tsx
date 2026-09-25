import type { UseQueryResult } from "@tanstack/react-query";
import { useState, type FormEvent, type ReactNode } from "react";
import { Button, ErrorState, Input, LoadingState } from "@kafka-nexus/ui-components";
import { ApiError } from "../lib/api";
import { useEmbedded } from "../embed/embedded";
import { setApiToken } from "../lib/token";

export function TokenPrompt() {
  const [value, setValue] = useState("");
  const { embedded, requestApiToken } = useEmbedded();

  if (embedded) {
    return (
      <div className="mx-auto flex max-w-sm flex-col gap-3 px-6 py-12">
        <h2 className="text-sm font-medium">API token required</h2>
        <p className="text-sm text-muted-foreground">
          The Kafka Nexus daemon requires a token. It is stored in VS Code&apos;s encrypted secret storage,
          never in this view.
        </p>
        <Button variant="primary" onClick={requestApiToken}>
          Set API token…
        </Button>
      </div>
    );
  }

  const submit = (e: FormEvent) => {
    e.preventDefault();

    if (value.trim()) setApiToken(value.trim());
  };

  return (
    <form onSubmit={submit} className="mx-auto flex max-w-sm flex-col gap-3 px-6 py-12">
      <h2 className="text-sm font-medium">API token required</h2>
      <p className="text-sm text-muted-foreground">
        This daemon requires a bearer token. It is kept in this tab&apos;s session storage only.
      </p>
      <label className="flex flex-col gap-1 text-xs uppercase tracking-wide text-muted-foreground">
        NEXUS_API_TOKEN
        <Input type="password" autoComplete="off" value={value} onChange={(e) => setValue(e.target.value)} />
      </label>
      <Button type="submit" variant="primary">
        Unlock
      </Button>
    </form>
  );
}

/** Standard loading / error / auth handling for a query, so pages only render the happy path. */
export function QueryBoundary<T>({
  query,
  label,
  children,
}: {
  query: Pick<UseQueryResult<T, unknown>, "data" | "error" | "isLoading" | "refetch">;
  label?: string;
  children: (data: T) => ReactNode;
}) {
  if (query.error) {
    const err =
      query.error instanceof ApiError
        ? query.error
        : new ApiError(
            {
              code: "INTERNAL_ERROR",
              message: String((query.error as Error)?.message ?? query.error),
              retriable: false,
            },
            0,
          );

    if (err.body.code === "UNAUTHORIZED") return <TokenPrompt />;

    return <ErrorState error={err.body} onRetry={() => void query.refetch()} />;
  }

  if (query.isLoading || query.data === undefined) return <LoadingState label={label} />;

  return <>{children(query.data)}</>;
}
