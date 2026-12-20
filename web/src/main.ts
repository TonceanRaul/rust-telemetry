import 'leaflet/dist/leaflet.css';
import './style.css';
import { startLive, stopLive } from './live';
import { loadHistory } from './history';

type Tab = 'live' | 'history' | 'about';

function show(tab: Tab): void {
  for (const b of document.querySelectorAll<HTMLButtonElement>('[data-tab]')) {
    b.setAttribute('aria-selected', String(b.dataset.tab === tab));
  }
  for (const name of ['live', 'history', 'about'] as const) {
    document.getElementById(`tab-${name}`)!.hidden = name !== tab;
  }
  if (tab === 'live') startLive();
  else stopLive();
  if (tab === 'history') void loadHistory();
  history.replaceState(null, '', `#${tab}`);
}

for (const b of document.querySelectorAll<HTMLButtonElement>('[data-tab]')) {
  b.addEventListener('click', () => show(b.dataset.tab as Tab));
}

const initial = location.hash.slice(1);
show(initial === 'history' || initial === 'about' ? initial : 'live');
