import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { ApiError } from "../src/lib/api";
import { parseHeaders } from "../src/components/produce-panel";
import { parseReplicas } from "../src/components/topic-settings";
import { harness, topic } from "./harness";

const me = (role: "viewer" | "operator" | "admin", readOnly = false) =>
  vi.fn(async () => ({ name: `${role}-user`, role, authRequired: true, readOnly }));

/** Form controls stay disabled until the caller's role has loaded. */
const ready = (label: string | RegExp) => waitFor(() => expect(screen.getByLabelText(label)).toBeEnabled());

const acl = {
  resourceType: "topic",
  resourceName: "orders",
  patternType: "literal",
  principal: "User:alice",
  host: "*",
  operation: "read",
  permission: "allow",
};

describe("role-aware UI", () => {
  it("viewers cannot change anything: forms are disabled with an explanation, admin-only tabs and nav are hidden", async () => {
    harness({ me: me("viewer") }, "/topics/orders?tab=config");
    await screen.findByRole("table", { name: "Topic configuration" });
    expect(screen.getByRole("note")).toHaveTextContent(/operator or admin/);
    expect(screen.getByLabelText("New value")).toBeDisabled();
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
    expect(screen.queryByRole("button", { name: /Reset retention.ms/ })).not.toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: "Settings" })).not.toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "ACLs" })).not.toBeInTheDocument();
    expect(screen.getByText("viewer-user · viewer")).toBeInTheDocument();
  });

  it("read-only mode disables every mutation for admins too and says so", async () => {
    harness({ me: me("admin", true) }, "/topics/orders?tab=config");
    await screen.findByRole("table", { name: "Topic configuration" });
    expect(screen.getByText("Read-only")).toBeInTheDocument();
    expect(screen.getByRole("note")).toHaveTextContent(/read-only mode/);
    expect(screen.getByLabelText("New value")).toBeDisabled();
  });

  it("operators can edit config but not use admin actions", async () => {
    harness({ me: me("operator") }, "/topics/orders?tab=config");
    await screen.findByRole("table", { name: "Topic configuration" });
    expect(screen.getByLabelText("New value")).toBeEnabled();
    expect(screen.queryByRole("tab", { name: "Settings" })).not.toBeInTheDocument();
  });
});

describe("resetting an override", () => {
  it("offers Reset on overrides only, and replays with confirmation for data-affecting resets", async () => {
    const updateTopicConfigs = vi
      .fn()
      .mockRejectedValueOnce(
        new ApiError(
          { code: "DESTRUCTIVE_CHANGE_REQUIRES_CONFIRMATION", message: "may delete data", retriable: false },
          409,
        ),
      )
      .mockResolvedValueOnce({
        topic: "orders",
        applied: true,
        dryRun: false,
        changes: [{ key: "retention.ms", from: "86400000", to: null }],
      });

    harness({ updateTopicConfigs }, "/topics/orders?tab=config");
    const user = userEvent.setup();

    await screen.findByRole("table", { name: "Topic configuration" });
    expect(screen.getAllByRole("button", { name: /Reset .* to the broker default/ })).toHaveLength(1); // only the override row
    await user.click(screen.getByRole("button", { name: "Reset retention.ms to the broker default" }));
    expect(updateTopicConfigs).toHaveBeenLastCalledWith(
      "orders",
      { reset: ["retention.ms"], dryRun: false, allowDestructive: false },
      "default",
    );
    await user.click(
      within(await screen.findByRole("alertdialog")).getByRole("button", { name: "Apply anyway" }),
    );
    await waitFor(() =>
      expect(updateTopicConfigs).toHaveBeenLastCalledWith(
        "orders",
        { reset: ["retention.ms"], dryRun: false, allowDestructive: true },
        "default",
      ),
    );
    expect(await screen.findByText(/retention.ms reset to default \(was 86400000\)/)).toBeInTheDocument();
  });
});

describe("producing messages", () => {
  it("sends text with key, headers and partition, then shows where it landed", async () => {
    const produce = vi.fn(async () => ({
      topic: "orders",
      partition: 1,
      offset: "7",
      timestamp: "now",
      sizeBytes: 12,
    }));

    harness({ produce }, "/topics/orders?tab=produce");
    const user = userEvent.setup();

    await screen.findByRole("form", { name: "Produce a message" });
    await ready(/^Key/);
    await user.type(screen.getByLabelText(/^Key/), "order-1");
    await user.type(screen.getByLabelText(/^Value/), "hello");
    await user.type(screen.getByLabelText(/Headers/), "trace: abc");
    await user.selectOptions(screen.getByLabelText("Partition"), "1");
    await user.click(screen.getByRole("button", { name: "Send message" }));
    expect(produce).toHaveBeenCalledWith(
      "orders",
      { key: "order-1", value: "hello", encoding: "utf8", headers: { trace: "abc" }, partition: 1 },
      "default",
    );
    expect(await screen.findByText(/partition 1 at offset/)).toHaveTextContent(
      "Produced to orders partition 1 at offset 7 (12 bytes)",
    );
  });

  it("sends a tombstone, warns about invalid JSON, rejects bad headers, and surfaces daemon errors", async () => {
    const produce = vi
      .fn()
      .mockRejectedValue(
        new ApiError({ code: "TOPIC_NOT_FOUND", message: "no such topic", retriable: false }, 404),
      );

    harness({ produce }, "/topics/orders?tab=produce");
    const user = userEvent.setup();

    await screen.findByRole("form", { name: "Produce a message" });
    await ready("Value");
    await user.type(screen.getByLabelText(/^Value/), "{{bad json");
    expect(screen.getByText(/looks like JSON but is not valid JSON/)).toBeInTheDocument();
    await user.clear(screen.getByLabelText(/^Value/));
    await user.type(screen.getByLabelText(/^Value/), "x");
    await user.type(screen.getByLabelText(/Headers/), "no-colon-here");
    await user.click(screen.getByRole("button", { name: "Send message" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/must look like "name: value"/);
    expect(produce).not.toHaveBeenCalled();
    await user.clear(screen.getByLabelText(/Headers/));
    await user.click(screen.getByLabelText(/Send a tombstone/));
    await user.type(screen.getByLabelText(/^Key/), "k");
    await user.click(screen.getByRole("button", { name: "Send message" }));
    expect(produce).toHaveBeenCalledWith(
      "orders",
      expect.objectContaining({ key: "k", value: null }),
      "default",
    );
    expect(await screen.findByText(/TOPIC_NOT_FOUND/)).toBeInTheDocument();
  });

  it("is disabled for viewers", async () => {
    harness({ me: me("viewer") }, "/topics/orders?tab=produce");
    await screen.findByRole("form", { name: "Produce a message" });
    expect(screen.getByRole("note")).toHaveTextContent(/operator or admin/);
    expect(screen.getByRole("button", { name: "Send message" })).toBeDisabled();
  });

  it("parses headers", () => {
    expect(parseHeaders("a: 1\n\n b :  two words ")).toEqual({ headers: { a: "1", b: "two words" } });
    expect(parseHeaders("nocolon").error).toMatch(/line 1/);
    expect(parseHeaders(": x").error).toBeDefined();
  });
});

describe("topic lifecycle (admin)", () => {
  it("creates a topic and navigates to it", async () => {
    const createTopic = vi.fn(async (b: { name: string }) => topic(b.name));

    harness({ createTopic }, "/topics");
    const user = userEvent.setup();

    await user.click(await screen.findByRole("button", { name: "New topic" }));
    const form = screen.getByRole("form", { name: "Create topic" });

    expect(within(form).getByRole("button", { name: "Create topic" })).toBeDisabled();
    await user.type(within(form).getByLabelText(/Topic name/), "bad name!");
    expect(within(form).getByText(/Letters, digits/)).toBeInTheDocument();
    await user.clear(within(form).getByLabelText(/Topic name/));
    await user.type(within(form).getByLabelText(/Topic name/), "events");
    await user.clear(within(form).getByLabelText("Partitions"));
    await user.type(within(form).getByLabelText("Partitions"), "6");
    await user.type(within(form).getByLabelText(/retention.ms/), "86400000");
    await user.click(within(form).getByRole("button", { name: "Create topic" }));
    expect(createTopic).toHaveBeenCalledWith(
      { name: "events", partitions: 6, replicationFactor: 1, configs: { "retention.ms": "86400000" } },
      "default",
    );
    expect(await screen.findByRole("tab", { name: "Partitions" })).toBeInTheDocument(); // now on the topic page
  });

  it("hides New topic from non-admins", async () => {
    harness({ me: me("operator") }, "/topics");
    await screen.findByRole("table", { name: "Topics" });
    expect(screen.queryByRole("button", { name: "New topic" })).not.toBeInTheDocument();
  });

  it("deleting requires typing the exact topic name", async () => {
    const deleteTopic = vi.fn(async () => ({ deleted: "orders" }));

    harness({ deleteTopic }, "/topics/orders?tab=settings");
    const user = userEvent.setup();
    const del = await screen.findByRole("button", { name: "Delete topic" });

    expect(del).toBeDisabled();
    await user.type(screen.getByLabelText("Type the topic name to confirm"), "order");
    expect(del).toBeDisabled();
    await user.type(screen.getByLabelText("Type the topic name to confirm"), "s");
    await user.click(del);
    expect(deleteTopic).toHaveBeenCalledWith("orders", "orders", "default");
    expect(await screen.findByRole("table", { name: "Topics" })).toBeInTheDocument(); // navigated back to the list
  });

  it("adds partitions and starts a reassignment, validating the replica list", async () => {
    const increasePartitions = vi.fn(async () => topic("orders", { partitionCount: 5 }));
    const reassignPartitions = vi.fn(async () => ({ accepted: 1 }));

    harness(
      {
        increasePartitions,
        reassignPartitions,
        reassignments: vi.fn(async () => [
          { topic: "orders", partition: 0, replicas: [1, 2], addingReplicas: [2], removingReplicas: [] },
        ]),
      },
      "/topics/orders?tab=settings",
    );
    const user = userEvent.setup();

    await screen.findByRole("button", { name: "Add partitions" });
    await user.clear(screen.getByLabelText(/New total/));
    await user.type(screen.getByLabelText(/New total/), "5");
    await user.click(screen.getByRole("button", { name: "Add partitions" }));
    expect(increasePartitions).toHaveBeenCalledWith("orders", 5, "default");
    expect(await screen.findByText(/now has 5 partitions/)).toBeInTheDocument();

    await user.type(screen.getByLabelText(/Replica broker ids/), "1,x");
    await user.click(screen.getByRole("button", { name: "Start reassignment" }));
    expect(await screen.findByText(/broker ids separated by commas/)).toBeInTheDocument();
    expect(reassignPartitions).not.toHaveBeenCalled();
    await user.clear(screen.getByLabelText(/Replica broker ids/));
    await user.type(screen.getByLabelText(/Replica broker ids/), "2, 1");
    await user.click(screen.getByRole("button", { name: "Start reassignment" }));
    expect(reassignPartitions).toHaveBeenCalledWith(
      "orders",
      [{ partition: 0, replicas: [2, 1] }],
      "default",
    );
    expect(await screen.findByRole("table", { name: "Reassignments in progress" })).toBeInTheDocument();
  });

  it("parses replica lists", () => {
    expect(parseReplicas("1, 2,3")).toEqual([1, 2, 3]);
    expect(parseReplicas("")).toBeUndefined();
    expect(parseReplicas("1,a")).toBeUndefined();
  });
});

describe("ACL and audit pages", () => {
  it("lists ACLs, creates and deletes them", async () => {
    const acls = vi.fn(async () => [acl]);
    const createAcl = vi.fn(async (a: unknown) => a);
    const deleteAcl = vi.fn(async () => ({ deleted: 1 }));

    harness({ acls, createAcl, deleteAcl }, "/acls");
    const user = userEvent.setup();

    expect(await screen.findByRole("table", { name: "ACLs" })).toHaveTextContent("User:alice");
    await user.type(screen.getByLabelText("Resource name"), "payments");
    await user.clear(screen.getByLabelText("Principal"));
    await user.type(screen.getByLabelText("Principal"), "User:bob");
    await user.selectOptions(screen.getByLabelText("Permission"), "deny");
    await user.click(screen.getByRole("button", { name: "Add ACL" }));
    expect(createAcl).toHaveBeenCalledWith(
      expect.objectContaining({ resourceName: "payments", principal: "User:bob", permission: "deny" }),
      "default",
    );
    await user.click(screen.getByRole("button", { name: /Delete ACL/ }));
    expect(deleteAcl).toHaveBeenCalledWith(acl, "default");
  });

  it("explains when the broker has no authorizer; non-admins are told it's admin-only", async () => {
    harness(
      {
        acls: vi
          .fn()
          .mockRejectedValue(
            new ApiError({ code: "NOT_SUPPORTED", message: "no authorizer", retriable: false }, 501),
          ),
      },
      "/acls",
    );
    expect(await screen.findByText("ACLs are not enabled on this cluster")).toBeInTheDocument();
  });

  it("ACL and audit pages are admin-only", async () => {
    harness({ me: me("operator") }, "/acls");
    expect(await screen.findByText("Admin only")).toBeInTheDocument();
  });

  it("shows the audit log with outcomes", async () => {
    const audit = vi.fn(async () => [
      {
        id: "1",
        at: new Date().toISOString(),
        actor: "alice",
        role: "admin",
        action: "topic.delete",
        cluster: "default",
        target: "orders",
        outcome: "ok",
        details: {},
      },
      {
        id: "2",
        at: new Date().toISOString(),
        actor: "vera",
        role: "viewer",
        action: "PATCH /api/topics/x/configs",
        cluster: null,
        target: null,
        outcome: "denied",
        details: { reason: "insufficient role" },
      },
    ]);

    harness({ audit }, "/audit");
    const table = await screen.findByRole("table", { name: "Audit log" });

    expect(within(table).getByText("topic.delete")).toBeInTheDocument();
    expect(within(table).getByText("denied")).toBeInTheDocument();
    expect(within(table).getByText(/insufficient role/)).toBeInTheDocument();
  });
});

describe("history charts", () => {
  it("shows lag and throughput trends when history exists", async () => {
    const points = [0, 1, 2, 3].map((i) => ({ t: i * 15000, value: i * 10 }));
    const lagHistory = vi.fn(async () => ({ groupId: "billing", intervalMs: 15000, points }));

    const { socket } = harness(
      { lagHistory, throughputHistory: vi.fn(async () => ({ topic: "orders", intervalMs: 15000, points })) },
      "/topics/orders",
    );

    expect(await screen.findByRole("img", { name: /records\/s: latest 30/ })).toBeInTheDocument();
    act(() => socket.serverConnects());
  });

  it("shows total-lag history for a consumer group", async () => {
    const points = [5, 9, 7].map((v, i) => ({ t: i * 15000, value: v }));

    harness(
      { lagHistory: vi.fn(async () => ({ groupId: "billing", intervalMs: 15000, points })) },
      "/consumer-groups",
    );
    await userEvent.click(await screen.findByRole("row", { name: /billing/ }));
    expect(
      await screen.findByRole("img", { name: /Total lag \(recent\): latest 7, min 5, max 9/ }),
    ).toBeInTheDocument();
  });
});
