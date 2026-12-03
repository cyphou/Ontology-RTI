import { UserRound } from 'lucide-react';
import { demoProfiles, type DemoProfile } from '../services/appearance-preferences.service';

type Props = {
  profile: DemoProfile;
  onChange: (profile: DemoProfile) => void;
};

/** A local presentation preset only; never use it for authorization. */
export function ProfileSwitcher({ profile, onChange }: Props) {
  return <label className="profile-switcher">
    <span className="profile-switcher-label"><UserRound size={15} aria-hidden="true" />Profil de démonstration</span>
    <select aria-label="Profil de démonstration" value={profile} onChange={(event) => onChange(event.target.value as DemoProfile)}>
      {demoProfiles.map((item) => <option key={item.id} value={item.id}>{item.label}</option>)}
    </select>
    <small>Onglets et visuels personnalisés · aucun droit n’est modifié.</small>
  </label>;
}
