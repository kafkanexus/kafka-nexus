import { createContext, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from "react";
import type { PublicClusterConfig } from "@kafka-nexus/shared-dto";
import { useClusters } from "./queries";

interface ClusterContextValue {
  clusters: PublicClusterConfig[];
  /** Selected cluster id (falls back to the first configured cluster). */
  clusterId: string | undefined;
  setClusterId: (id: string) => void;
  isLoading: boolean;
  error: unknown;
}

const ClusterContext = createContext<ClusterContextValue | null>(null);
const STORAGE_KEY = "kafka-nexus.cluster";

function readStored(): string | undefined {
  try {
    return localStorage.getItem(STORAGE_KEY) ?? undefined;
  } catch {
    return undefined;
  }
}

export function ClusterProvider({ children }: { children: ReactNode }) {
  const query = useClusters();
  const [chosen, setChosen] = useState<string | undefined>(readStored);
  const clusters = useMemo(() => query.data ?? [], [query.data]);
  const clusterId = clusters.some((c) => c.id === chosen) ? chosen : clusters[0]?.id;

  useEffect(() => {
    try {
      if (clusterId) localStorage.setItem(STORAGE_KEY, clusterId);
    } catch {
      /* storage unavailable */
    }
  }, [clusterId]);

  const setClusterId = useCallback((id: string) => setChosen(id), []);

  const value = useMemo(
    () => ({ clusters, clusterId, setClusterId, isLoading: query.isLoading, error: query.error }),
    [clusters, clusterId, setClusterId, query.isLoading, query.error],
  );

  return <ClusterContext.Provider value={value}>{children}</ClusterContext.Provider>;
}

export function useCluster(): ClusterContextValue {
  const v = useContext(ClusterContext);

  if (!v) throw new Error("ClusterProvider is missing");

  return v;
}
