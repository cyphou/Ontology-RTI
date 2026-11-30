import { PlanningReview } from "./PlanningReview.js";
import { PlanningScenario } from "./PlanningScenario.js";
import { ModelInputProposal } from "./ModelInputProposal.js";

export type DataAppSchema = {
    PlanningScenario: PlanningScenario;
    PlanningReview: PlanningReview;
    ModelInputProposal: ModelInputProposal;
};

export const schema = [PlanningScenario, PlanningReview, ModelInputProposal];