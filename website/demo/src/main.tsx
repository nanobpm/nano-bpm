import React from "react";
import { createRoot } from "react-dom/client";
import "bpmn-js/dist/assets/diagram-js.css";
import "bpmn-js/dist/assets/bpmn-font/css/bpmn-embedded.css";
import "./styles.css";
import { App } from "./App";
import { DeliveryPanel } from "./DeliveryPanel";

createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    {new URLSearchParams(location.search).has("delivery") ? <DeliveryPanel /> : <App />}
  </React.StrictMode>,
);
