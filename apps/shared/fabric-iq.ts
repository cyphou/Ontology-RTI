export async function queryFabricIq(
    url: string,
    question: string,
    source: "Fabric IQ" | "Work IQ" = "Fabric IQ",
): Promise<{ answer: string; evidence: string[] }> {
    const prompt = question.trim();
    if (!prompt || prompt.length > 2000) {
        throw new Error(`${source} requires a question between 1 and 2000 characters.`);
    }

    const response = await fetch(url.trim(), {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        credentials: "include",
        redirect: "error",
        body: JSON.stringify({ question: prompt }),
        signal: AbortSignal.timeout(20_000),
    });
    if (!response.ok) {
        throw new Error(`${source} gateway returned HTTP ${response.status}.`);
    }

    const payload: unknown = await response.json();
    if (!payload || typeof payload !== "object" || !("answer" in payload)
        || typeof payload.answer !== "string" || !payload.answer.trim()) {
        throw new Error(`${source} gateway returned no answer.`);
    }
    const evidence = "evidence" in payload && Array.isArray(payload.evidence)
        ? payload.evidence.flatMap((item: unknown) => typeof item === "string" && item.trim() ? [item.trim()] : []).slice(0, 5)
        : [];
    return { answer: payload.answer.trim(), evidence };
}
