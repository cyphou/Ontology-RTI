import { ArrowDown, ArrowUp, SlidersHorizontal } from 'lucide-react';
import { demoProfiles, type DemoProfile } from '../services/appearance-preferences.service';
import { defaultViewLayout, moveVisibleTab, planningViews, visualSections, type ViewLayout } from '../services/view-customization.service';

type Props = { profile: DemoProfile; layout: ViewLayout; storageAvailable: boolean; onChange: (layout: ViewLayout) => void };

export function ViewCustomization({ profile, layout, storageAvailable, onChange }: Props) {
  const visibleTabs = layout.tabOrder.filter((tab) => !layout.hiddenTabs.includes(tab));
  return <details className="view-customization">
    <summary><SlidersHorizontal size={16} aria-hidden="true" /> Personnaliser ma vue</summary>
    <div className="view-customization-panel">
      <div><h2>{demoProfiles.find((item) => item.id === profile)?.label} · espace personnalisé</h2>
        <p>Onglets et visuels mémorisés pour ce profil dans ce navigateur, partagés entre les comptes qui l’utilisent. Masquer un onglet ne retire aucun droit. Les raccourcis réaffichent leur onglet cible.</p></div>
      {!storageAvailable && <p role="status">Stockage local indisponible : ces choix ne sont conservés que pour cette session.</p>}
      <fieldset><legend>Page d’accueil du profil</legend>
        <label className="view-trend-mode">Ouvrir au démarrage<select aria-label="Page d’accueil du profil" value={layout.startView} onChange={(event) => onChange({ ...layout, startView: event.target.value as ViewLayout['startView'] })}>{visibleTabs.map((tab) => <option key={tab} value={tab}>{tab}</option>)}</select></label>
        <p>Appliqué au prochain chargement, au changement de profil ou à l’import d’une sauvegarde. Ce choix ne quitte pas la page actuelle. Si cet onglet est masqué, l’accueil revient à Enterprise Overview. Aucun droit n’est modifié.</p>
      </fieldset>
      <fieldset><legend>Onglets visibles</legend><div className="view-choice-grid">{planningViews.map((tab) => <label key={tab}>
        <input type="checkbox" aria-label={`Afficher l’onglet ${tab}`} checked={!layout.hiddenTabs.includes(tab)} disabled={tab === 'Enterprise Overview'} onChange={(event) => onChange({ ...layout, hiddenTabs: event.target.checked ? layout.hiddenTabs.filter((item) => item !== tab) : [...layout.hiddenTabs, tab] })} />{tab}{tab === 'Enterprise Overview' && <small>toujours accessible</small>}
      </label>)}</div></fieldset>
      <fieldset><legend>Ordre des onglets</legend>
        <p>La liste ci-dessous suit l’ordre de navigation, de gauche à droite. Les onglets masqués conservent leur place ; réaffichez-les pour les déplacer. La vue d’ensemble reste accessible.</p>
        <ol className="view-tab-order">{visibleTabs.map((tab, index) => <li key={tab}>
          <span>{index + 1}. {tab}</span>
          <div><button type="button" aria-label={`Avancer l’onglet ${tab}`} disabled={index === 0} onClick={() => onChange(moveVisibleTab(layout, tab, -1))}><ArrowUp size={16} aria-hidden="true" /></button><button type="button" aria-label={`Reculer l’onglet ${tab}`} disabled={index === visibleTabs.length - 1} onClick={() => onChange(moveVisibleTab(layout, tab, 1))}><ArrowDown size={16} aria-hidden="true" /></button></div>
        </li>)}</ol>
        <button className="view-order-reset" type="button" onClick={() => onChange({ ...layout, tabOrder: [...planningViews] })}>Rétablir l’ordre des onglets</button>
      </fieldset>
      <fieldset><legend>Visuels de synthèse</legend><div className="view-choice-grid">{visualSections.map(({ key, label }) => <label key={key}>
        <input type="checkbox" aria-label={label} checked={layout.visuals[key]} onChange={(event) => onChange({ ...layout, visuals: { ...layout.visuals, [key]: event.target.checked } })} />{label}
      </label>)}</div>
        <label className="view-trend-mode">Présentation de la tendance<select aria-label="Présentation de la tendance" value={layout.trendMode} onChange={(event) => onChange({ ...layout, trendMode: event.target.value as ViewLayout['trendMode'] })}><option value="bars">Histogramme</option><option value="table">Tableau de chiffres</option></select></label>
        <p>La tendance concerne les vues d’ensemble et Finance. Ces réglages ne changent ni les données ni les visuels du rapport Power BI intégré.</p>
      </fieldset>
      <fieldset><legend>Disposition & style</legend>
        <div className="view-presentation-controls">
          <label>Cartes KPI par ligne<select aria-label="Cartes KPI par ligne" value={layout.kpiColumns} onChange={(event) => onChange({ ...layout, kpiColumns: event.target.value as ViewLayout['kpiColumns'] })}><option value="auto">Automatique</option><option value="2">2 colonnes</option><option value="4">4 colonnes · grand écran</option></select></label>
          <label>Style des cartes KPI<select aria-label="Style des cartes KPI" value={layout.cardStyle} onChange={(event) => onChange({ ...layout, cardStyle: event.target.value as ViewLayout['cardStyle'] })}><option value="accent">Accentué</option><option value="minimal">Épuré</option></select></label>
          <label className="view-presentation-checkbox"><input type="checkbox" aria-label="Afficher les icônes des KPI" checked={layout.showMetricIcons} onChange={(event) => onChange({ ...layout, showMetricIcons: event.target.checked })} />Afficher les icônes des KPI</label>
          <label htmlFor="view-chart-height">Hauteur de l’histogramme <output htmlFor="view-chart-height">{layout.chartHeight}px</output><input id="view-chart-height" type="range" min="150" max="350" step="10" value={layout.chartHeight} disabled={!layout.visuals.trend || layout.trendMode !== 'bars'} onChange={(event) => onChange({ ...layout, chartHeight: Number(event.target.value) })} /></label>
        </div>
        <p>Les colonnes s’adaptent aux petits écrans. Les mentions de source et les avertissements restent toujours visibles. La hauteur ne s’applique qu’à l’histogramme de tendance.</p>
      </fieldset>
      <div className="view-customization-actions"><button type="button" onClick={() => onChange({ ...layout, hiddenTabs: [], visuals: { metrics: true, signals: true, trend: true, map: true } })}>Tout afficher</button><button type="button" onClick={() => onChange(defaultViewLayout(profile))}>Rétablir ce profil</button></div>
    </div>
  </details>;
}