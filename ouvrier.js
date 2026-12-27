import { loadPyodide } from './python/pyodide.mjs';

const TOTAL = +'15285855', vrai = self.fetch.bind(self); let recus = 0, dit = 0;
self.fetch = async (...a) => {
  const r = await vrai(...a);
  if (r.ok && r.body) (async () => {
    for (const l = r.clone().body.getReader(); ;) {
      const { done, value } = await l.read(); if (done) return;
      recus += value.byteLength; const p = Math.min(1, recus / TOTAL); if (p - dit > .009) { dit = p; postMessage({ part: p }) }
    }
  })().catch(() => { });
  return r;
};

const V = new URL(self.location).search, dire = (etape, plus) => postMessage({ etape, ...plus });
let base = null, moteur = null, metier, version, suite = Promise.resolve();

const attendre = r => new Promise((ok, non) => { r.onsuccess = () => ok(r.result); r.onerror = () => non(r.error) });
async function ouvrirBase() {
  const r = indexedDB.open('storeline-demo', 1);
  r.onupgradeneeded = () => r.result.createObjectStore('magasins');
  return attendre(r);
}
async function lire() {
  const s = base.transaction('magasins').objectStore('magasins'), f = await attendre(s.get(metier));
  if (!f) return null;
  const [morceaux, ...documents] = await Promise.all([attendre(s.getAll(IDBKeyRange.bound([metier, 'b', 0], [metier, 'b', Math.ceil(f.taille / 65536) - 1]))), ...f.noms.map(n => attendre(s.get([metier, 'd', n])))]);
  return { ...f, morceaux, documents };
}
const ecrire = p => new Promise((ok, non) => {
  const t = base.transaction('magasins', 'readwrite'), s = t.objectStore('magasins');
  t.oncomplete = ok; t.onerror = t.onabort = () => non(t.error);
  if (!p) { s.delete(metier); s.delete(IDBKeyRange.bound([metier], [metier, []])); return }
  for (const [i, x] of p.morceaux) s.put(x, [metier, 'b', i]);
  for (const [n, x] of p.documents) s.put(x, [metier, 'd', n]);
  s.put({ etat: p.etat, taille: p.taille, noms: p.noms, le: Date.now(), version }, metier);
});

let prevenu = false;
async function garder() {
  if (!base) return;
  try { const p = moteur.photo(), v = p.toJs({ dict_converter: Object.fromEntries }); p.destroy(); await ecrire(v); prevenu = false }
  catch (e) { console.warn('garder', String(e.message || e)); moteur.oublier(); if (!prevenu) { prevenu = true; postMessage({ plein: true }) } }
}

async function demarrer(m) {
  ({ metier, version } = m);
  try { base = await ouvrirBase() } catch { postMessage({ plein: true }) }
  const garde = base && !m.neuf ? await lire().catch(() => null) : null;
  try {
    dire(1);
    const paquet = fetch('moteur.zip' + V).then(r => { if (!r.ok) throw Error('moteur ' + r.status); return r.arrayBuffer() });
    paquet.catch(() => { });
    const py = await loadPyodide({ indexURL: new URL('./python/', self.location).href });
    dire(2);
    py.unpackArchive(new Uint8Array(await paquet), 'zip', { extractDir: '/moteur' });
    py.runPython("import sys; sys.path.insert(0, '/moteur')");
    moteur = py.pyimport('moteur');
    dire(3);
    moteur.demarrer(metier, version, garde ? py.toPy(garde) : null);
    await moteur.ouvrir();
    if (!garde) suite = suite.then(garder);
    dire(4);
  } catch (e) {
    console.error(String(e.message || e));
    if (garde) { await ecrire(null).catch(() => { }); postMessage({ refaire: true }) } else postMessage({ panne: String(e.message || e).slice(-300) });
  }
}

onmessage = ({ data: d }) => {
  if (d.metier) return demarrer(d);
  suite = suite.then(async () => {
    let r;
    try {
      r = await moteur.traiter(d.methode, d.adresse, d.entetes, new Uint8Array(d.corps || 0));
      const [statut, entetes, corps] = r.toJs({ dict_converter: Object.fromEntries });
      if (d.methode !== 'GET' && statut < 400) await garder();
      postMessage({ n: d.n, statut, entetes, corps }, [corps.buffer]);
    } catch (e) { console.error(String(e.message || e)); postMessage({ n: d.n, statut: 500, entetes: { 'content-type': 'application/json' }, corps: new TextEncoder().encode('{"erreur":"La démo a eu un souci. Rechargez la page."}') }) }
    finally { r?.destroy?.() }
  });
};
