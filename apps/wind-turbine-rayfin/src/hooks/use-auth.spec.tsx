import { act, render, screen, waitFor } from "@testing-library/react";
import type { OpaqueSession } from "@microsoft/rayfin-auth";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { AuthProvider } from "@/hooks/use-auth";
import { useAuth } from "@/hooks/auth.context";
import type { IAuthService } from "@/services/rayfin-auth.service";

function SessionProbe() {
    const { isAuthenticated, session } = useAuth();
    return (
        <div>
            <span>{isAuthenticated ? "authenticated" : "signed out"}</span>
            <span>{session?.user?.email ?? "no user"}</span>
        </div>
    );
}

describe("AuthProvider", () => {
    beforeEach(() => {
        vi.clearAllMocks();
    });

    it("tracks Rayfin sign-in and sign-out session events", async () => {
        let notifySessionChange: ((session: OpaqueSession | null) => void) | undefined;
        const unsubscribe = vi.fn();
        const authService: IAuthService = {
            initEmbeddedAuth: vi.fn().mockResolvedValue(null),
            onSessionChange: vi.fn((callback) => {
                notifySessionChange = callback;
                callback(null);
                return unsubscribe;
            }),
        };

        const { unmount } = render(
            <AuthProvider rayfinAuthService={authService}>
                <SessionProbe />
            </AuthProvider>,
        );

        await waitFor(() => expect(authService.initEmbeddedAuth).toHaveResolved());
        expect(screen.getByText("signed out")).toBeVisible();

        act(() => {
            notifySessionChange?.({
                user: { id: "wind-user", email: "operator@example.com" },
                isAuthenticated: true,
                isAnonymous: false,
            });
        });
        expect(screen.getByText("authenticated")).toBeVisible();
        expect(screen.getByText("operator@example.com")).toBeVisible();

        act(() => notifySessionChange?.(null));
        expect(screen.getByText("signed out")).toBeVisible();
        expect(screen.getByText("no user")).toBeVisible();

        unmount();
        expect(unsubscribe).toHaveBeenCalledOnce();
    });
});
