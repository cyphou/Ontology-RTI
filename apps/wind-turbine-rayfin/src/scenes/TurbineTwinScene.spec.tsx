import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import TurbineTwinScene from "./TurbineTwinScene";

vi.mock("@/lib/scene-renderer", () => ({
    createResilientRenderer: () => null,
    WEBGL_UNAVAILABLE_HTML: "<p>3D view unavailable</p>",
}));

describe("Turbine twin readouts", () => {
    it("uses readable status colors on the light overlay", () => {
        render(<TurbineTwinScene
            paused
            turbine={{ windMs: 15, nacelleTempC: 71, vibrationMmS: 9, powerKw: 1200, status: "alarm" }}
        />);

        expect(screen.getByText("15 m/s")).toHaveStyle({ color: "var(--wind-healthy)" });
        expect(screen.getByText("71°C")).toHaveStyle({ color: "var(--wind-warning)" });
        expect(screen.getByText("9 mm/s")).toHaveStyle({ color: "var(--wind-alarm)" });
    });
});
