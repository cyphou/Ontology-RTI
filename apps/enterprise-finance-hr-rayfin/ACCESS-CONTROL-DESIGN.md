# Proposition : accès par groupes pour l’application Finance + HR

**Statut : conception uniquement. Aucun des contrôles ci-dessous n’est encore appliqué.**
L’application est une démonstration sur données synthétiques ; ne pas y stocker de données RH réelles.

## État actuel et limites

- Les pages React sont accessibles à tous les utilisateurs pouvant ouvrir l’application. Les masquer côté navigateur ne protège ni leurs données ni leurs API.
- Les entités Rayfin `PlanningScenario`, `PlanningReview` et `ModelInputProposal` accordent actuellement toutes les actions au rôle `authenticated`. Les propositions sont partagées entre utilisateurs et l’identité du réviseur n’est pas enregistrée.
- Le rapport Power BI, le modèle sémantique et le Data Agent disposent de leurs propres autorisations. L’accès à l’application ne remplace pas ces contrôles ; les rôles du modèle existant ne constituent pas une configuration RLS/OLS de production complète.
- Le workspace HR a été inspecté le 27 novembre 2026 : un utilisateur administrateur y était affecté et aucun groupe n’y était affecté. Cette liste ne démontre ni l’absence de groupes Entra ni l’absence d’autres accès directs à des éléments.

## Proposition de groupes et de pages

Les noms ci-dessous sont des rôles fonctionnels proposés, pas des groupes créés ou identifiés dans Entra. Les droits effectifs sont l’union des groupes autorisés ; l’absence d’identité ou une erreur de résolution entraîne un refus pour les fonctions protégées.

| Groupe fonctionnel proposé | Pages / fonctions proposées | Limite |
| --- | --- | --- |
| Lecteurs | Vue d’ensemble, Graph | Données agrégées autorisées uniquement |
| Finance | Finance, rapport Power BI | Permissions du modèle et du rapport vérifiées séparément |
| RH | Workforce, Exceptions | Agrégats uniquement, suppression des petits groupes côté source |
| Planificateurs | Planning, Model inputs : créer et consulter les propositions | Aucune modification du budget ou des effectifs approuvés |
| Administrateurs de l’application | Administration des associations groupe → page et action | Ne confère pas automatiquement les droits RH, Finance, Power BI ou Entra |

L’accès à Ask Fabric IQ / Data Agent doit être défini séparément et rester désactivé dans l’application tant que la passerelle déléguée et les protections de données ne sont pas opérationnelles. L’administrateur ne doit pas obtenir implicitement l’accès aux données sensibles.

## Page d’administration proposée

La page permettrait à un administrateur autorisé de consulter les groupes Entra existants et d’affecter des permissions prédéfinies aux pages et aux opérations. Elle ne gérerait pas les membres Entra par défaut. Les ajouts ou retraits de membres restent dans Entra ; cette opération nécessite une autorisation distincte et une décision explicite.

Une API serveur authentifiée doit enregistrer les changements, vérifier le rôle administrateur pour chaque appel, journaliser acteur, date, anciennes et nouvelles règles, et empêcher la suppression accidentelle du dernier administrateur. Les identifiants de groupe doivent être des object IDs stables du tenant ; ne jamais autoriser le navigateur à s’auto-attribuer un rôle ni utiliser un secret partagé côté client. Les modifications doivent être versionnées et testées contre les conflits concurrents. Une révocation doit s’appliquer après une durée documentée et courte ; invalider les caches de décision quand une règle change.

## Application effective des droits

1. Authentifier l’utilisateur et obtenir une identité fiable côté serveur. Vérifier tenant, audience et validité des jetons ; gérer les groupes imbriqués et le dépassement de taille des claims à l’aide d’une résolution Microsoft Graph autorisée. En cas d’échec, refuser l’accès protégé.
2. Évaluer les groupes et règles côté serveur, puis exposer au client uniquement les capacités autorisées. Les pages sont masquées pour l’ergonomie, mais chaque lecture, écriture et commande doit vérifier l’autorisation côté serveur.
3. Remplacer les permissions Rayfin trop larges par des politiques appliquées au backend ou par une API contrôlée. Vérifier que les utilisateurs ne peuvent pas contourner ces règles en appelant directement GraphQL, SQL ou une autre API. Préserver les données existantes et prévoir un retour arrière avant toute migration.
4. Protéger séparément le rapport, le modèle et les données sous-jacentes par permissions Fabric et RLS/OLS adaptées. Les rôles Member/Contributor/Admin de workspace peuvent donner un accès plus large et ne doivent pas être utilisés comme simple audience de lecture ; tester les permissions effectives et les chemins d’accès directs. Le lien Data Agent n’est pas une garantie d’accès exclusivement agrégé.
5. Pour la passerelle IA, appliquer le contrôle des groupes et l’identité déléguée, puis utiliser une source exclusivement agrégée avec suppression et protection contre l’inférence. Ne pas utiliser l’identité du propriétaire comme substitut silencieux aux droits des utilisateurs.

## Validation avant activation

- Choisir les groupes et leurs object IDs, désigner au moins un administrateur et décider qui gère l’appartenance des groupes.
- Tester au minimum les profils sans groupe, lecteur, finance, RH, planificateur et administrateur, ainsi que l’appartenance multiple, les groupes imbriqués, les jetons expirés et les erreurs Graph.
- Vérifier les accès directs aux API, à SQL, au modèle, au rapport et à l’agent, les opérations interdites, la révocation, l’audit et le rétablissement après erreur.
- Ne pas publier de page d’administration donnant l’apparence de droits effectifs avant que les protections backend et les tests multi-identités soient réellement en place.