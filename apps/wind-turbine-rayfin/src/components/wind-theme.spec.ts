import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const dashboardStyles = readFileSync(join(dirname(fileURLToPath(import.meta.url)), "wind-fleet-dashboard.css"), "utf8");

describe("Wind palette", () => {
    it("keeps body text, actions, and status labels above WCAG AA contrast", () => {
        const style = document.createElement("style");
        style.textContent = dashboardStyles;
        document.head.append(style);

        try {
            const rules = Array.from(style.sheet!.cssRules);
            const rule = (selector: string) => {
                const match = rules.find((entry): entry is CSSStyleRule =>
                    "selectorText" in entry && typeof entry.selectorText === "string"
                        && entry.selectorText.replace(/\s+/g, " ") === selector,
                );
                if (!match) throw new Error(`Missing palette rule: ${selector}`);
                return match.style;
            };
            const palette = rule(".wind-app-shell, .wind-dashboard");
            const resolve = (value: string) => {
                const variable = /^var\((--[^)]+)\)$/.exec(value.trim());
                return variable ? palette.getPropertyValue(variable[1]).trim() : value.trim();
            };
            const luminance = (value: string) => {
                const probe = document.createElement("span");
                probe.style.color = resolve(value);
                document.body.append(probe);
                const color = getComputedStyle(probe).color;
                probe.remove();
                const components = /^rgb\((\d+),\s*(\d+),\s*(\d+)\)$/.exec(color);
                if (!components) throw new Error(`Unresolved palette color: ${value}`);
                const channels = components.slice(1).map((part) => {
                    const channel = Number(part) / 255;
                    return channel <= 0.04045 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4;
                });
                return channels[0] * 0.2126 + channels[1] * 0.7152 + channels[2] * 0.0722;
            };
            const contrast = (foreground: string, background: string) => {
                const values = [luminance(foreground), luminance(background)].sort((a, b) => a - b);
                return (values[1] + 0.05) / (values[0] + 0.05);
            };
            const canvas = palette.getPropertyValue("--wind-canvas");
            const card = rule(".wind-panel").getPropertyValue("background");
            const primary = rule(".wind-dashboard .wind-primary");
            const header = rule(".wind-app-shell .header-shell").getPropertyValue("background");
            const nav = rule(".wind-app-shell .nav-wow").getPropertyValue("background");
            const activeNav = rule(".wind-app-shell .nav-active-item");
            const combinations = [
                ["body text", palette.getPropertyValue("--wind-ink"), canvas],
                ["secondary text", palette.getPropertyValue("--wind-muted"), canvas],
                ["header text", palette.getPropertyValue("--wind-ink"), header],
                ["navigation text", palette.getPropertyValue("--wind-muted"), nav],
                ["active navigation", activeNav.getPropertyValue("color"), activeNav.getPropertyValue("background")],
                ["links", palette.getPropertyValue("--wind-blue"), card],
                ["primary action", primary.getPropertyValue("color"), primary.getPropertyValue("background")],
                ...[".wind-app-shell .incident-elevated", ".wind-app-shell .incident-critical"].map((selector) => {
                    const banner = rule(selector);
                    return [selector, banner.getPropertyValue("color"), banner.getPropertyValue("background")];
                }),
                ...[".wind-status", '.wind-status[data-status="warning"]', '.wind-status[data-status="alarm"]'].map((selector) => {
                    const status = rule(selector);
                    return [selector, status.getPropertyValue("color"), status.getPropertyValue("background")];
                }),
            ];

            for (const [label, foreground, background] of combinations) {
                expect(contrast(foreground, background), label).toBeGreaterThanOrEqual(4.5);
            }
        } finally {
            style.remove();
        }
    });
});
