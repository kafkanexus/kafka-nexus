import type { QueryClient } from "@tanstack/react-query";
import { useState, type FormEvent } from "react";
import {
  Button,
  DataTable,
  EmptyState,
  ErrorState,
  Input,
  LoadingState,
  StatusBadge,
  type Column,
} from "@kafka-nexus/ui-components";
import { AclOperationSchema, AclResourceTypeSchema, type AclEntry } from "@kafka-nexus/shared-dto";
import { ErrorNote, Field, ReadOnlyNotice } from "../components/field";
import { ApiError } from "../lib/api";
import { useCluster } from "../lib/cluster-context";
import { useAbilities, useAcls, useTopicMutation } from "../lib/queries";

const aclKey = (a: AclEntry) =>
  [a.resourceType, a.resourceName, a.patternType, a.principal, a.host, a.operation, a.permission].join("|");

export function AclPage() {
  const { clusterId } = useCluster();
  const { isAdmin, canAdmin, readOnly } = useAbilities();
  const acls = useAcls(clusterId, isAdmin);
  const invalidate = (qc: QueryClient) => void qc.invalidateQueries({ queryKey: ["acls"] });
  const create = useTopicMutation(clusterId, (api, a: AclEntry) => api.createAcl(a, clusterId), invalidate);
  const remove = useTopicMutation(clusterId, (api, a: AclEntry) => api.deleteAcl(a, clusterId), invalidate);

  const [form, setForm] = useState({
    resourceType: "topic",
    resourceName: "",
    patternType: "literal",
    principal: "User:",
    host: "*",
    operation: "read",
    permission: "allow",
  });

  const set = (k: keyof typeof form) => (e: { target: { value: string } }) =>
    setForm((f) => ({ ...f, [k]: e.target.value }));

  const onSubmit = (e: FormEvent) => {
    e.preventDefault();
    create.mutate(form as AclEntry);
  };

  if (!isAdmin) return <EmptyState title="Admin only" description="Managing ACLs requires the admin role." />;

  const columns: Column<AclEntry>[] = [
    {
      id: "res",
      header: "Resource",
      sortValue: (a) => `${a.resourceType}:${a.resourceName}`,
      cell: (a) => (
        <span className="font-mono">
          {a.resourceType}:{a.resourceName}
          {a.patternType === "prefixed" ? "*" : ""}
        </span>
      ),
    },
    {
      id: "principal",
      header: "Principal",
      sortValue: (a) => a.principal,
      cell: (a) => <span className="font-mono">{a.principal}</span>,
    },
    { id: "host", header: "Host", cell: (a) => <span className="font-mono">{a.host}</span> },
    { id: "op", header: "Operation", sortValue: (a) => a.operation, cell: (a) => a.operation },
    {
      id: "perm",
      header: "",
      cell: (a) => (
        <StatusBadge tone={a.permission === "allow" ? "success" : "danger"}>{a.permission}</StatusBadge>
      ),
    },
    {
      id: "del",
      header: "",
      align: "right",
      cell: (a) => (
        <Button
          size="sm"
          variant="ghost"
          disabled={!canAdmin || remove.isPending}
          onClick={() => remove.mutate(a)}
          aria-label={`Delete ACL ${aclKey(a)}`}
        >
          Delete
        </Button>
      ),
    },
  ];

  const unsupported = acls.error instanceof ApiError && acls.error.body.code === "NOT_SUPPORTED";

  return (
    <div className="flex flex-col gap-4 p-4">
      <h1 className="text-base font-semibold">Access control lists</h1>
      {!canAdmin && (
        <ReadOnlyNotice
          reason={
            readOnly
              ? "The daemon is in read-only mode: ACL changes are disabled."
              : "ACL changes require the admin role."
          }
        />
      )}
      {unsupported ? (
        <EmptyState
          title="ACLs are not enabled on this cluster"
          description="The broker has no authorizer configured (authorizer.class.name), so it cannot store ACLs."
        />
      ) : (
        <>
          <form
            onSubmit={onSubmit}
            aria-label="Create ACL"
            className="flex flex-wrap items-end gap-2 rounded border border-border bg-card p-3"
          >
            <Field label="Resource type">
              <select
                value={form.resourceType}
                onChange={set("resourceType")}
                className="h-8 rounded border border-input bg-card px-2 text-sm"
                disabled={!canAdmin}
              >
                {AclResourceTypeSchema.options.map((o) => (
                  <option key={o}>{o}</option>
                ))}
              </select>
            </Field>
            <Field label="Resource name">
              <Input
                value={form.resourceName}
                onChange={set("resourceName")}
                className="w-44 font-mono"
                disabled={!canAdmin}
              />
            </Field>
            <Field label="Pattern">
              <select
                value={form.patternType}
                onChange={set("patternType")}
                className="h-8 rounded border border-input bg-card px-2 text-sm"
                disabled={!canAdmin}
              >
                <option>literal</option>
                <option>prefixed</option>
              </select>
            </Field>
            <Field label="Principal">
              <Input
                value={form.principal}
                onChange={set("principal")}
                className="w-40 font-mono"
                disabled={!canAdmin}
              />
            </Field>
            <Field label="Host">
              <Input
                value={form.host}
                onChange={set("host")}
                className="w-24 font-mono"
                disabled={!canAdmin}
              />
            </Field>
            <Field label="Operation">
              <select
                value={form.operation}
                onChange={set("operation")}
                className="h-8 rounded border border-input bg-card px-2 text-sm"
                disabled={!canAdmin}
              >
                {AclOperationSchema.options.map((o) => (
                  <option key={o}>{o}</option>
                ))}
              </select>
            </Field>
            <Field label="Permission">
              <select
                value={form.permission}
                onChange={set("permission")}
                className="h-8 rounded border border-input bg-card px-2 text-sm"
                disabled={!canAdmin}
              >
                <option>allow</option>
                <option>deny</option>
              </select>
            </Field>
            <Button
              type="submit"
              variant="primary"
              disabled={!canAdmin || create.isPending || !form.resourceName}
            >
              Add ACL
            </Button>
          </form>
          <ErrorNote error={create.error ?? remove.error} />
          <section className="rounded border border-border bg-card">
            {acls.isLoading ? (
              <LoadingState label="Loading ACLs…" />
            ) : acls.error ? (
              <ErrorState
                error={
                  acls.error instanceof ApiError
                    ? acls.error.body
                    : { code: "INTERNAL_ERROR", message: "Could not load ACLs" }
                }
                onRetry={() => void acls.refetch()}
              />
            ) : (
              <DataTable
                caption="ACLs"
                columns={columns}
                rows={acls.data ?? []}
                getRowId={aclKey}
                initialSort={{ columnId: "res", direction: "asc" }}
                empty={
                  <EmptyState
                    title="No ACLs"
                    description="No access control entries exist on this cluster."
                  />
                }
              />
            )}
          </section>
        </>
      )}
    </div>
  );
}
