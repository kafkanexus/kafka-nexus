import { createContext, useContext, type ReactNode } from "react";

interface EmbeddedInfo {
  /** True when running inside the VS Code webview (data comes through the extension host). */
  embedded: boolean;
  /** Ask the host to prompt for the daemon API token. */
  requestApiToken?: () => void;
}

const EmbeddedContext = createContext<EmbeddedInfo>({ embedded: false });

export function EmbeddedProvider({ value, children }: { value: EmbeddedInfo; children: ReactNode }) {
  return <EmbeddedContext.Provider value={value}>{children}</EmbeddedContext.Provider>;
}

export const useEmbedded = () => useContext(EmbeddedContext);
