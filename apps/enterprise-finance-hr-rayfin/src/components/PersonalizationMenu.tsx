import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { SlidersHorizontal, X } from 'lucide-react';

export function PersonalizationMenu({ children }: { children: ReactNode }) {
  const [open, setOpen] = useState(false);
  const panelId = useId();
  const root = useRef<HTMLDivElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const closeButton = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (!open) return;
    closeButton.current?.focus();
    const dismiss = (event: KeyboardEvent) => {
      if (event.key === 'Escape') { setOpen(false); trigger.current?.focus(); }
    };
    const outside = (event: PointerEvent) => {
      if (event.target instanceof Node && !root.current?.contains(event.target)) setOpen(false);
    };
    document.addEventListener('keydown', dismiss);
    document.addEventListener('pointerdown', outside);
    return () => { document.removeEventListener('keydown', dismiss); document.removeEventListener('pointerdown', outside); };
  }, [open]);

  return <div className="personalization-menu" ref={root}>
    <button className="personalization-trigger" type="button" ref={trigger} aria-expanded={open} aria-controls={panelId} onClick={() => setOpen(!open)}><SlidersHorizontal size={17} aria-hidden="true" />Personnaliser</button>
    <section className="personalization-panel" id={panelId} aria-label="Personnalisation de mon espace" hidden={!open}>
      <div className="personalization-heading"><div><h2>Mon espace</h2><p>Profil, apparence, onglets et visuels</p></div><button type="button" ref={closeButton} aria-label="Fermer la personnalisation" onClick={() => { setOpen(false); trigger.current?.focus(); }}><X size={20} aria-hidden="true" /></button></div>
      {children}
    </section>
  </div>;
}