import { afterEach, describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import { useAuth } from "@/hooks/auth.context";
import { AuthGate } from "@/components/auth-gate.component";

vi.mock("@/hooks/auth.context", () => ({
    useAuth: vi.fn(),
}));

describe("AuthGate", () => {
    afterEach(() => {
        vi.unstubAllEnvs();
    });

    it("allows explicit local demo mode and labels the unauthenticated preview", () => {
        vi.stubEnv("VITE_LOCAL_DEMO_MODE", "true");
        vi.mocked(useAuth).mockReturnValue({
            session: null,
            isAuthenticated: false,
            isLoading: false,
            error: null,
        });

        render(<AuthGate><p>Wind demo</p></AuthGate>);

        expect(screen.getByText("Wind demo")).toBeVisible();
        expect(screen.getByRole("status")).toHaveTextContent("Local demo · Fabric authentication is not active");
    });

    it("continues to block unauthenticated users when local demo mode is off", () => {
        vi.stubEnv("VITE_LOCAL_DEMO_MODE", "false");
        vi.mocked(useAuth).mockReturnValue({
            session: null,
            isAuthenticated: false,
            isLoading: false,
            error: null,
        });

        render(<AuthGate><p>Wind demo</p></AuthGate>);

        expect(screen.queryByText("Wind demo")).not.toBeInTheDocument();
        expect(screen.getByRole("heading", { name: "Can't open this app outside Fabric" })).toBeVisible();
    });
});
