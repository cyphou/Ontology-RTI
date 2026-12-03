import { PlanningReview } from "./PlanningReview.js";
import { PlanningScenario } from "./PlanningScenario.js";
import { ModelInputProposal } from "./ModelInputProposal.js";
import { KpiReviewComment } from "./KpiReviewComment.js";

export type DataAppSchema = {
    PlanningScenario: PlanningScenario;
    PlanningReview: PlanningReview;
    ModelInputProposal: ModelInputProposal;
    KpiReviewComment: KpiReviewComment;
};

export const schema = [PlanningScenario, PlanningReview, ModelInputProposal, KpiReviewComment];