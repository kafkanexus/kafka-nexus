import { QueryClient, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  createContext,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import type { TopicConfigOverrideInput } from "@kafka-nexus/shared-dto";
import { ApiClient, ApiError } from "./api";
import { getApiToken, subscribeApiToken } from "./token";

const ApiContext = createContext<ApiClient | null>(null);

export function makeQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 5_000,
        refetchOnWindowFocus: true,
        // Don't hammer a failing daemon; auth/validation errors are never retried.
        retry: (count, err) => err instanceof ApiError && (err.body.retriable ?? false) && count < 2,
      },
    },
  });
}

export function ApiProvider({ client, children }: { client?: ApiClient; children: ReactNode }) {
  const token = useSyncExternalStore(subscribeApiToken, getApiToken, getApiToken);
  const queryClient = useQueryClient();
  const previousToken = useRef(token);
  useEffect(() => {
    // A new token can turn earlier 401 failures into successes: refetch everything.
    if (previousToken.current !== token) {
      previousToken.current = token;
      void queryClient.resetQueries();
    }
  }, [token, queryClient]);
  const api = useMemo(
    () =>
      client ?? new ApiClient({ baseUrl: import.meta.env.VITE_NEXUS_API_URL ?? "", getToken: () => token }),
    [client, token],
  );
  return <ApiContext.Provider value={api}>{children}</ApiContext.Provider>;
}

export function useApi(): ApiClient {
  const api = useContext(ApiContext);
  if (!api) throw new Error("ApiProvider is missing");
  return api;
}

export const keys = {
  clusters: ["clusters"] as const,
  status: (c?: string) => ["status", c] as const,
  topics: (c?: string) => ["topics", c] as const,
  topic: (c: string | undefined, n: string) => ["topic", c, n] as const,
  configs: (c: string | undefined, n: string) => ["configs", c, n] as const,
  groups: (c?: string) => ["groups", c] as const,
  group: (c: string | undefined, g: string) => ["group", c, g] as const,
};

export function useClusters() {
  const api = useApi();
  return useQuery({ queryKey: keys.clusters, queryFn: () => api.clusters() });
}

export function useClusterStatus(cluster: string | undefined) {
  const api = useApi();
  return useQuery({
    queryKey: keys.status(cluster),
    queryFn: () => api.clusterStatus(cluster!),
    enabled: !!cluster,
    refetchInterval: 15_000,
  });
}

export function useTopics(cluster: string | undefined) {
  const api = useApi();
  return useQuery({
    queryKey: keys.topics(cluster),
    queryFn: () => api.topics(cluster),
    enabled: !!cluster,
    refetchInterval: 20_000,
  });
}

export function useTopic(cluster: string | undefined, name: string) {
  const api = useApi();
  return useQuery({
    queryKey: keys.topic(cluster, name),
    queryFn: () => api.topic(name, cluster),
    enabled: !!cluster,
    refetchInterval: 10_000,
  });
}

export function useTopicConfigs(cluster: string | undefined, name: string) {
  const api = useApi();
  return useQuery({
    queryKey: keys.configs(cluster, name),
    queryFn: () => api.topicConfigs(name, cluster),
    enabled: !!cluster,
  });
}

export function useUpdateTopicConfigs(cluster: string | undefined, name: string) {
  const api = useApi();
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: TopicConfigOverrideInput) => api.updateTopicConfigs(name, body, cluster),
    onSuccess: (result) => {
      if (result.applied) void qc.invalidateQueries({ queryKey: keys.configs(cluster, name) });
    },
  });
}

export function useConsumerGroups(cluster: string | undefined) {
  const api = useApi();
  return useQuery({
    queryKey: keys.groups(cluster),
    queryFn: () => api.consumerGroups(cluster),
    enabled: !!cluster,
    refetchInterval: 15_000,
  });
}

export function useConsumerGroup(cluster: string | undefined, groupId: string | undefined) {
  const api = useApi();
  return useQuery({
    queryKey: keys.group(cluster, groupId ?? ""),
    queryFn: () => api.consumerGroup(groupId!, cluster),
    enabled: !!cluster && !!groupId,
  });
}
