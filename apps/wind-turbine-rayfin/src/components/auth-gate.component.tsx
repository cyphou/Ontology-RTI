//-----------------------------------------------------------------------
// <copyright company="Microsoft Corporation">
//        Copyright (c) Microsoft Corporation.  All rights reserved.
//        Licensed under the MIT license. See LICENSE file in the project root for full license information.
// </copyright>
//-----------------------------------------------------------------------

import { type ReactNode } from "react";

import { useAuth } from "@/hooks/auth.context";
import { isLocalDemoMode } from "@/lib/local-demo-mode";

interface AuthGateProps {
    children: ReactNode;
}

export function AuthGate({ children }: AuthGateProps) {
    const { isLoading, isAuthenticated } = useAuth();

    if (isLoading) {
        return (
            <div className="wind-app-shell flex min-h-screen items-center justify-center bg-background">
                <div className="text-sm text-muted-foreground">
                    Connecting to Fabric…
                </div>
            </div>
        );
    }

    if (!isAuthenticated) {
        if (isLocalDemoMode()) {
            return (
                <>
                    {children}
                    <div role="status" className="fixed bottom-3 right-3 z-[300] rounded-lg border border-amber-300 bg-amber-100 px-3 py-2 text-xs font-medium text-wind-warning shadow-lg">
                        Local demo · Fabric authentication is not active
                    </div>
                </>
            );
        }

        return (
            <div className="wind-app-shell flex min-h-screen items-center justify-center bg-background p-4">
                <div className="w-full max-w-md text-center">
                    <h2 className="mb-2 text-lg font-semibold text-foreground">
                        Can't open this app outside Fabric
                    </h2>
                    <p className="mb-4 text-sm text-muted-foreground">
                        Opening apps connected to semantic models outside of the Fabric portal is not supported at this time.
                    </p>
                </div>
            </div>
        );
    };
    
    return <>{children}</>;
}