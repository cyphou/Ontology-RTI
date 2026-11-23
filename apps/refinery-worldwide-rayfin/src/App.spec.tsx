//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { describe, it, expect, vi } from "vitest";
import { act, render } from "@testing-library/react";
import App from "@/App";

vi.mock("@/lib/rayfin-client", () => ({
    getRayfinClient: () => { throw new Error("Offline smoke test"); },
}));
vi.mock("@/services/live-telemetry.service", async (importOriginal) => ({
    ...await importOriginal<typeof import("@/services/live-telemetry.service")>(),
    isLiveTelemetryConfigured: () => false,
}));

describe("App", () => {
    it("renders without throwing", async () => {
        await act(async () => { render(<App />); });
    });

    it("mounts content into the document", async () => {
        await act(async () => { render(<App />); });
        expect(document.body).not.toBeEmptyDOMElement();
    });
});
