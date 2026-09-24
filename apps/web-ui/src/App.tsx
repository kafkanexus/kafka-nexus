import { Route, Routes } from "react-router-dom";
import { EmptyState } from "@kafka-nexus/ui-components";
import { AppShell } from "./components/app-shell";
import { ConsumerGroupsPage } from "./pages/consumer-groups-page";
import { OverviewPage } from "./pages/overview-page";
import { TopicDetailPage } from "./pages/topic-detail-page";
import { TopicsPage } from "./pages/topics-page";

export function App() {
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route index element={<OverviewPage />} />
        <Route path="topics" element={<TopicsPage />} />
        <Route path="topics/:name" element={<TopicDetailPage />} />
        <Route path="consumer-groups" element={<ConsumerGroupsPage />} />
        <Route path="*" element={<EmptyState title="Page not found" />} />
      </Route>
    </Routes>
  );
}
