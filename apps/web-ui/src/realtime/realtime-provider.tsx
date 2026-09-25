import {
  createContext,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from "react";
import type {
  ApiErrorBody,
  ClusterStatus,
  ConsumerGroupLag,
  KafkaMessagePayload,
  TopicSubscribeInput,
} from "@kafka-nexus/shared-dto";
import { getApiToken, subscribeApiToken } from "../lib/token";
import { MessageBuffer } from "./message-buffer";
import { RealtimeClient, type RealtimeState } from "./realtime-client";

const RealtimeContext = createContext<RealtimeClient | null>(null);

/** Owns the single RealtimeClient for the app. Connection lifecycle lives here, not in components. */
export function RealtimeProvider({ children, client }: { children: ReactNode; client?: RealtimeClient }) {
  const instance = useMemo(
    () =>
      client ?? new RealtimeClient({ url: import.meta.env.VITE_NEXUS_API_URL ?? "", getToken: getApiToken }),
    [client],
  );

  useEffect(() => {
    instance.connect();
    const offToken = subscribeApiToken(() => instance.reconnect());

    return () => {
      offToken();
      instance.disconnect();
    };
  }, [instance]);

  return <RealtimeContext.Provider value={instance}>{children}</RealtimeContext.Provider>;
}

function useClient(): RealtimeClient {
  const c = useContext(RealtimeContext);

  if (!c) throw new Error("RealtimeProvider is missing");

  return c;
}

export function useRealtimeState(): RealtimeState {
  const c = useClient();

  return useSyncExternalStore(c.subscribeState, c.getState, c.getState);
}

/** Live cluster status pushed by the daemon (undefined until the first snapshot). */
export function useClusterStatusStream(
  cluster: string | undefined,
  enabled = true,
): { status?: ClusterStatus; error?: ApiErrorBody } {
  const client = useClient();
  const [state, setState] = useState<{ status?: ClusterStatus; error?: ApiErrorBody }>({});

  useEffect(() => {
    if (!enabled || !cluster) return;

    setState({});

    return client.subscribeCluster(
      { cluster, intervalMs: 5000 },
      { onStatus: (status) => setState({ status }), onError: (error) => setState((s) => ({ ...s, error })) },
    );
  }, [client, cluster, enabled]);

  return state;
}

/** Live consumer-group lag snapshots. */
export function useConsumerLagStream(
  cluster: string | undefined,
  groupId: string | undefined,
): { lag?: ConsumerGroupLag; error?: ApiErrorBody } {
  const client = useClient();
  const [state, setState] = useState<{ lag?: ConsumerGroupLag; error?: ApiErrorBody }>({});

  useEffect(() => {
    if (!cluster || !groupId) return;

    setState({});

    return client.subscribeLag(
      { cluster, groupId, intervalMs: 5000 },
      { onLag: (lag) => setState({ lag }), onError: (error) => setState((s) => ({ ...s, error })) },
    );
  }, [client, cluster, groupId]);

  return state;
}

export type StreamStatus = "idle" | "starting" | "streaming" | "ended" | "error";

export interface TopicStream {
  messages: KafkaMessagePayload[];
  evicted: number;
  status: StreamStatus;
  error?: ApiErrorBody;
  /** Set when the connection dropped and resumed: records may be missing between the two points. */
  gapDetected: boolean;
  clear(): void;
}

const FLUSH_INTERVAL_MS = 100;

/**
 * Streams a topic into a bounded buffer. Incoming messages are batched into React state at ~10 Hz
 * so a hot topic doesn't trigger a render per record. Pass `params = null` to stay unsubscribed
 * (which also releases the server-side Kafka consumer).
 */
export function useTopicStream(params: TopicSubscribeInput | null, capacity = 2000): TopicStream {
  const client = useClient();
  const buffer = useRef(new MessageBuffer(capacity));
  const dirty = useRef(false);
  const [view, setView] = useState<Pick<TopicStream, "messages" | "evicted">>({ messages: [], evicted: 0 });
  const [status, setStatus] = useState<StreamStatus>("idle");
  const [error, setError] = useState<ApiErrorBody>();
  const [gapDetected, setGap] = useState(false);
  const key = params ? JSON.stringify(params) : null;

  useEffect(() => {
    if (!key) {
      setStatus("idle");

      return;
    }

    const p = JSON.parse(key) as TopicSubscribeInput;

    setStatus("starting");
    setError(undefined);
    setGap(false);

    const flush = setInterval(() => {
      if (!dirty.current) return;

      dirty.current = false;
      setView({ messages: buffer.current.snapshot(), evicted: buffer.current.evicted });
    }, FLUSH_INTERVAL_MS);

    const unsubscribe = client.subscribeTopic(p, {
      onSubscribed: ({ resumed }) => {
        setStatus("streaming");

        if (resumed) setGap(true);
      },
      onMessage: (m) => {
        buffer.current.push(m);
        dirty.current = true;
      },
      onEnded: (e) => setStatus(e.reason === "error" ? "error" : "ended"),
      onError: (e) => {
        setError(e);
        setStatus("error");
      },
    });

    return () => {
      clearInterval(flush);
      unsubscribe();
    };
  }, [client, key]);

  return {
    ...view,
    status,
    error,
    gapDetected,
    clear: () => {
      buffer.current.clear();
      setView({ messages: [], evicted: 0 });
    },
  };
}
