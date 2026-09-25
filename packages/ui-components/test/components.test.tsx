import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { KafkaMessagePayload, PartitionDetails, TopicMetadata } from "@kafka-nexus/shared-dto";
import {
  ClusterSelector,
  ConnectionIndicator,
  ErrorState,
  LagIndicator,
  LoadingState,
  MessageViewer,
  PartitionTable,
  Sparkline,
  TopicTable,
  formatCount,
  formatMessageData,
  lagLevel,
} from "../src";

const partition = (id: number, over: Partial<PartitionDetails> = {}): PartitionDetails => ({
  partitionId: id,
  leader: 1,
  replicas: [1, 2],
  isr: [1, 2],
  offlineReplicas: [],
  underReplicated: false,
  ...over,
});

const topic = (name: string, over: Partial<TopicMetadata> = {}): TopicMetadata => ({
  name,
  isInternal: false,
  partitionCount: 3,
  replicationFactor: 2,
  underReplicatedPartitions: 0,
  offlinePartitions: 0,
  partitions: [],
  ...over,
});

const msg = (offset: number, over: Partial<KafkaMessagePayload> = {}): KafkaMessagePayload => ({
  clusterId: "c",
  topic: "orders",
  partition: 0,
  offset: String(offset),
  timestamp: new Date(1_700_000_000_000 + offset).toISOString(),
  timestampMs: 1_700_000_000_000 + offset,
  key: { encoding: "utf8", data: `key-${offset}`, sizeBytes: 5, truncated: false },
  value: { encoding: "utf8", data: `{"n":${offset}}`, sizeBytes: 8, truncated: false },
  headers: [],
  valueFormat: "json",
  ...over,
});

describe("TopicTable", () => {
  it("renders rows, health badges and internal marker", () => {
    render(
      <TopicTable
        topics={[
          topic("b-topic", { underReplicatedPartitions: 1 }),
          topic("a-topic"),
          topic("__offsets", { isInternal: true, offlinePartitions: 2 }),
        ]}
      />,
    );
    expect(screen.getByRole("table", { name: "Topics" })).toBeInTheDocument();
    expect(screen.getByText("1 under-replicated")).toBeInTheDocument();
    expect(screen.getByText("2 offline")).toBeInTheDocument();
    expect(screen.getByText("internal")).toBeInTheDocument();
    const rows = screen.getAllByRole("row").slice(1);

    expect(within(rows[0]!).getByText("__offsets")).toBeInTheDocument(); // sorted by name asc
  });

  it("supports keyboard activation and arrow navigation", async () => {
    const onSelect = vi.fn();
    const user = userEvent.setup();

    render(<TopicTable topics={[topic("a"), topic("b")]} onSelect={onSelect} />);
    const rows = screen.getAllByRole("row").slice(1);

    rows[0]!.focus();
    await user.keyboard("{ArrowDown}");
    expect(rows[1]).toHaveFocus();
    await user.keyboard("{Enter}");
    expect(onSelect).toHaveBeenCalledWith(expect.objectContaining({ name: "b" }));
  });

  it("shows an empty state", () => {
    render(<TopicTable topics={[]} />);
    expect(screen.getByText("No topics")).toBeInTheDocument();
  });

  it("sorts when a header is clicked and exposes aria-sort", async () => {
    const user = userEvent.setup();

    render(<TopicTable topics={[topic("a", { partitionCount: 1 }), topic("b", { partitionCount: 9 })]} />);
    await user.click(screen.getByRole("button", { name: /Partitions/ }));
    await user.click(screen.getByRole("button", { name: /Partitions/ }));
    expect(screen.getByRole("columnheader", { name: /Partitions/ })).toHaveAttribute(
      "aria-sort",
      "descending",
    );
    expect(within(screen.getAllByRole("row")[1]!).getByText("b")).toBeInTheDocument();
  });
});

describe("PartitionTable", () => {
  it("flags out-of-sync replicas and leaderless partitions", () => {
    render(
      <PartitionTable
        partitions={[
          partition(0, {
            isr: [1],
            underReplicated: true,
            earliestOffset: "0",
            latestOffset: "100",
            messageCount: "100",
          }),
          partition(1, { leader: -1 }),
        ]}
      />,
    );
    expect(screen.getByText(/out of sync: 2/)).toBeInTheDocument();
    expect(screen.getByText("none")).toBeInTheDocument();
  });
});

describe("state components", () => {
  it("ErrorState shows code + message and retries", async () => {
    const onRetry = vi.fn();

    render(
      <ErrorState error={{ code: "BROKER_UNAVAILABLE", message: "cannot reach broker" }} onRetry={onRetry} />,
    );
    expect(screen.getByRole("alert")).toHaveTextContent("cannot reach broker");
    expect(screen.getByText("BROKER_UNAVAILABLE")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalled();
  });
  it("LoadingState is a polite status", () => {
    render(<LoadingState label="Loading topics…" />);
    expect(screen.getByRole("status")).toHaveTextContent("Loading topics…");
  });
  it("ConnectionIndicator and LagIndicator communicate state in text", () => {
    render(
      <>
        <ConnectionIndicator state="reconnecting" />
        <LagIndicator lag={25_000} />
      </>,
    );
    expect(screen.getByText("Reconnecting")).toBeInTheDocument();
    expect(screen.getByText("critical")).toBeInTheDocument();
    expect(lagLevel(10)).toBe("ok");
    expect(lagLevel(2000)).toBe("warn");
    expect(formatCount(1_234_567)).toBe("1.23M");
  });
  it("ClusterSelector reports changes", async () => {
    const onChange = vi.fn();

    render(
      <ClusterSelector
        clusters={[
          { id: "a", name: "Alpha" },
          { id: "b", name: "Beta" },
        ]}
        value="a"
        onChange={onChange}
      />,
    );
    await userEvent.selectOptions(screen.getByLabelText("Cluster"), "b");
    expect(onChange).toHaveBeenCalledWith("b");
  });
});

describe("MessageViewer", () => {
  it("shows an empty state with no messages", () => {
    render(<MessageViewer messages={[]} follow onFollowChange={() => {}} />);
    expect(screen.getByText("Waiting for messages")).toBeInTheDocument();
  });

  it("virtualizes large lists (only a window of rows is rendered)", () => {
    render(
      <MessageViewer
        messages={Array.from({ length: 5000 }, (_, i) => msg(i))}
        follow={false}
        onFollowChange={() => {}}
        evicted={120}
      />,
    );
    expect(screen.getByText(/5,000 buffered/)).toHaveTextContent("120 older dropped");
    expect(screen.getAllByRole("option").length).toBeLessThan(80);
  });

  it("selecting a row shows pretty-printed JSON, key and headers", async () => {
    const m = msg(1, {
      headers: [{ key: "trace", value: { encoding: "utf8", data: "abc", sizeBytes: 3, truncated: false } }],
      schemaId: 7,
    });

    render(<MessageViewer messages={[m]} follow={false} onFollowChange={() => {}} />);
    await userEvent.click(screen.getAllByRole("option")[0]!);
    const detail = screen.getByRole("region", { name: "Message detail" });

    expect(detail).toHaveTextContent('"n": 1');
    expect(detail).toHaveTextContent("trace=abc");
    expect(detail).toHaveTextContent("schema #7");
  });

  it("handles binary, null and truncated payloads", async () => {
    const bin = msg(2, {
      valueFormat: "binary",
      value: { encoding: "base64", data: "/+4AAQ==", sizeBytes: 4, truncated: false },
    });

    const nul = msg(3, { value: null, valueFormat: "empty" });

    const big = msg(4, {
      valueFormat: "text",
      value: { encoding: "utf8", data: "abc", sizeBytes: 999_999, truncated: true },
    });

    render(<MessageViewer messages={[bin, nul, big]} follow={false} onFollowChange={() => {}} />);
    await userEvent.click(screen.getAllByRole("option")[0]!);
    expect(screen.getByRole("region", { name: "Message detail" })).toHaveTextContent("/+4AAQ==");
    await userEvent.click(screen.getAllByRole("option")[2]!);
    expect(screen.getByText(/truncated/)).toBeInTheDocument();
    expect(formatMessageData(null)).toContain("null");
    expect(formatMessageData(nul.value)).toContain("null");
  });

  it("toggles follow", async () => {
    const onFollow = vi.fn();

    render(<MessageViewer messages={[msg(1)]} follow onFollowChange={onFollow} />);
    await userEvent.click(screen.getByRole("button", { name: "Follow" }));
    expect(onFollow).toHaveBeenCalledWith(false);
  });
});

describe("decoded values and sparkline", () => {
  it("shows decoded JSON by default with a raw toggle, and surfaces decode failures", async () => {
    const decoded = msg(1, {
      schemaId: 5,
      valueFormat: "binary",
      value: { encoding: "base64", data: "AAAABQ==", sizeBytes: 4, truncated: false },
      decoded: { format: "avro", schemaId: 5, json: '{\n  "id": 1\n}' },
    });

    const failed = msg(2, {
      schemaId: 6,
      decoded: { format: "avro", schemaId: 6, error: "Payload does not match schema #6" },
    });

    render(<MessageViewer messages={[decoded, failed]} follow={false} onFollowChange={() => {}} />);
    expect(screen.getAllByRole("option")[0]).toHaveTextContent('{ "id": 1 }'); // list preview uses the decoded value
    await userEvent.click(screen.getAllByRole("option")[0]!);
    const detail = screen.getByRole("region", { name: "Message detail" });

    expect(detail).toHaveTextContent("decoded · avro");
    expect(detail).toHaveTextContent('"id": 1');
    await userEvent.click(within(detail).getByRole("button", { name: "raw" }));
    expect(detail).toHaveTextContent("AAAABQ==");
    await userEvent.click(screen.getAllByRole("option")[1]!);
    expect(screen.getByText("decode failed")).toHaveAttribute("title", "Payload does not match schema #6");
  });

  it("Sparkline summarizes the series accessibly and handles too little data", () => {
    const { rerender } = render(<Sparkline label="Total lag" points={[{ t: 0, value: 5 }]} />);

    expect(screen.getByText(/collecting data/)).toBeInTheDocument();
    rerender(
      <Sparkline
        label="Total lag"
        points={[
          { t: 0, value: 5 },
          { t: 1, value: 50 },
          { t: 2, value: 20 },
        ]}
      />,
    );
    expect(
      screen.getByRole("img", { name: "Total lag: latest 20, min 5, max 50 over 3 samples" }),
    ).toBeInTheDocument();
  });
});
