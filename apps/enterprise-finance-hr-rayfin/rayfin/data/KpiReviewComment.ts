import { authenticated, date, decimal, entity, text, uuid } from "@microsoft/rayfin-core";

/** Immutable human review of a displayed synthetic aggregate KPI snapshot; never edits source facts. */
@entity()
@authenticated("create", { policy: (claims, item) => claims.sub.eq(item.reviewerId) })
@authenticated("read")
export class KpiReviewComment {
    @uuid() id!: string;
    @text({ max: 96, unique: true }) reviewId!: string;
    @text({ max: 48 }) metricKey!: string;
    @text({ max: 120 }) metricLabel!: string;
    @decimal() observedValue!: number;
    @text({ max: 24 }) sourceState!: string;
    @text({ max: 64 }) scopeLabel!: string;
    @text({ max: 32 }) disposition!: string;
    @text({ max: 1000 }) comment!: string;
    @text({ max: 96 }) reviewerId!: string;
    @date() createdAt!: Date;
}
