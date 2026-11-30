import { authenticated, date, decimal, entity, text, uuid } from "@microsoft/rayfin-core";

/** Synthetic enterprise-wide planning values only; not an approved source budget. */
@entity()
@authenticated("*")
export class ModelInputProposal {
    @uuid() id!: string;
    @text({ max: 96, unique: true }) proposalId!: string;
    @date() createdAt!: Date;
    @text({ max: 24 }) baselineSource!: string;
    @decimal() proposedBudget!: number;
    @decimal() proposedFte!: number;
}