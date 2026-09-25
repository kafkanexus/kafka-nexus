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
import { Role } from "@kafka-nexus/shared-dto";
import { ApiClient, ApiError } from "./api";
import { getApiToken, getTokenVersion, subscribeApiToken } from "./token";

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
  const version = useSyncExternalStore(subscribeApiToken, getTokenVersion, getTokenVersion);
  const token = getApiToken();
  const queryClient = useQueryClient();
  const previousToken = useRef(version);

  useEffect(() => {
    // A new token can turn earlier 401 failures into successes: refetch everything.
    if (previousToken.current !== version) {
      previousToken.current = version;
      void queryClient.resetQueries();
    }
  }, [version, queryClient]);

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

export function useMe() {
  const api = useApi();

  return useQuery({ queryKey: ["me"], queryFn: () => api.me(), staleTime: 60_000 });
}

/** What the current caller may do. Read-only mode disables every mutation for every role. */
export function useAbilities() {
  const me = useMe().data;
  const writable = !!me && !me.readOnly;

  return {
    me,
    readOnly: me?.readOnly ?? false,
    canOperate: writable && (me.role === Role.operator || me.role === Role.admin),
    canAdmin: writable && me.role === Role.admin,
    isAdmin: me?.role === Role.admin,
  };
}

export function useTopicMutation<TVars, TResult>(
  cluster: string | undefined,
  fn: (api: ApiClient, vars: TVars) => Promise<TResult>,
  invalidate: (qc: QueryClient) => void = (qc) => void qc.invalidateQueries({ queryKey: ["topics"] }),
) {
  const api = useApi();
  const qc = useQueryClient();

  return useMutation({ mutationFn: (vars: TVars) => fn(api, vars), onSuccess: () => invalidate(qc) });
}

export function useAcls(cluster: string | undefined, enabled: boolean) {
  const api = useApi();

  return useQuery({
    queryKey: ["acls", cluster],
    queryFn: () => api.acls(cluster),
    enabled: enabled && !!cluster,
    retry: false,
  });
}

export function useAudit(enabled: boolean) {
  const api = useApi();

  return useQuery({ queryKey: ["audit"], queryFn: () => api.audit(200), enabled, refetchInterval: 10_000 });
}

export function useLagHistory(cluster: string | undefined, group: string | undefined) {
  const api = useApi();

  return useQuery({
    queryKey: ["lag-history", cluster, group],
    queryFn: () => api.lagHistory(group!, cluster),
    enabled: !!cluster && !!group,
    refetchInterval: 15_000,
  });
}

export function useThroughputHistory(cluster: string | undefined, topic: string | undefined) {
  const api = useApi();

  return useQuery({
    queryKey: ["throughput-history", cluster, topic],
    queryFn: () => api.throughputHistory(topic!, cluster),
    enabled: !!cluster && !!topic,
    refetchInterval: 15_000,
  });
}

export function useReassignments(cluster: string | undefined, topic: string) {
  const api = useApi();

  return useQuery({
    queryKey: ["reassignments", cluster, topic],
    queryFn: () => api.reassignments(topic, cluster),
    enabled: !!cluster,
    refetchInterval: 5_000,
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
