import { build } from "vite";
import { describe, expect, it } from "vitest";

describe("production scene loading", () => {
    it("loads both scenes with the entry instead of requesting them on navigation", async () => {
        const result = await build({ build: { write: false, reportCompressedSize: false } });
        if (Array.isArray(result) || !("output" in result)) {
            throw new Error("Expected one production bundle");
        }

        const chunks = result.output.filter((item) => item.type === "chunk");
        const entry = chunks.find((chunk) => chunk.isEntry);
        if (!entry) {
            throw new Error("Production entry chunk not found");
        }

        const byName = new Map(chunks.map((chunk) => [chunk.fileName, chunk]));
        const reachable = new Set<string>();
        const pending = [entry.fileName];
        while (pending.length) {
            const name = pending.pop()!;
            if (reachable.has(name)) continue;
            reachable.add(name);
            const chunk = byName.get(name);
            if (!chunk) throw new Error(`Missing static chunk: ${name}`);
            pending.push(...chunk.imports);
        }

        const moduleIds = [...reachable].flatMap((name) =>
            Object.keys(byName.get(name)!.modules).map((id) => id.replaceAll("\\", "/")),
        );
        expect(moduleIds.some((id) => id.endsWith("/src/scenes/WindFarmScene.tsx"))).toBe(true);
        expect(moduleIds.some((id) => id.endsWith("/src/scenes/TurbineTwinScene.tsx"))).toBe(true);
    }, 60_000);
});
