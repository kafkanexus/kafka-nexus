import { QueryClientProvider, type QueryClient } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { ClusterProvider } from "./lib/cluster-context";
import { ApiProvider } from "./lib/queries";
import type { ApiClient } from "./lib/api";
import { RealtimeProvider } from "./realtime/realtime-provider";
import type { RealtimeClient } from "./realtime/realtime-client";

/** REST (React Query) → realtime (socket store) → cluster selection. Components see hooks only. */
export function Providers({
  queryClient,
  api,
  realtime,
  children,
}: {
  queryClient: QueryClient;
  api?: ApiClient;
  realtime?: RealtimeClient;
  children: ReactNode;
}) {
  return (
    <QueryClientProvider client={queryClient}>
      <ApiProvider client={api}>
        <RealtimeProvider client={realtime}>
          <ClusterProvider>{children}</ClusterProvider>
        </RealtimeProvider>
      </ApiProvider>
    </QueryClientProvider>
  );
}
