'use strict';

const $ = id => document.getElementById(id);
const el = (tag, text, cls) => {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (cls) node.className = cls;
  return node;
};
const fmt = value => value == null || !Number.isFinite(Number(value)) ? '—' : Number(value).toLocaleString('es-ES');
const posEs = {NOUN:'Sustantivo',VERB:'Verbo',ADJ:'Adjetivo',ADV:'Adverbio',PROPN:'Nombre propio',PRON:'Pronombre',ADP:'Adposición',DET:'Determinante',NUM:'Numeral',CONJ:'Conjunción',CCONJ:'Conjunción coordinante',SCONJ:'Conjunción subordinante',INTJ:'Interjección',PART:'Partícula',AUX:'Auxiliar',PUNCT:'Puntuación',SYM:'Símbolo',X:'Otro'};
const themeEs = {Animals:'Animales',Food:'Comida',Space:'Espacio',Mixed:'Variado','Mixed (fallback)':'Variado (alternativo)'};
const statusEs = {running:'en ejecución',stopped:'detenido',error:'error',connected:'conectado',finished:'finalizado',demo:'demo',completed:'completado',reconnecting:'reconectando'};
const eventEs = {edit:'edición',new:'página nueva'};
const errorEs = {
  'Gold snapshot not published. Run phase 5.':'Los datos aún no se han publicado. Ejecuta el paso de publicación y vuelve a cargar la página.',
  'Unknown theme':'Ese tema no está disponible. Elige otro e inténtalo de nuevo.',
  'Not enough suitable words. Ingest a larger sample.':'No hay palabras suficientes para esta partida. Prueba otro tema o carga una muestra mayor.',
  'Failed to fetch':'No se pudo conectar con el servidor. Comprueba que la aplicación esté en marcha y vuelve a intentarlo.'
};
const state = {summary:null, offset:0, lastCount:0, currentPuzzle:null, first:null, found:new Set(), wordsRequest:0, activeTab:'home'};

async function api(path) {
  const response = await fetch(path, {cache:'no-store'});
  if (!response.ok) {
    let message;
    try { message = (await response.json()).detail; } catch {}
    throw new Error(typeof message === 'string' ? message : `HTTP ${response.status}`);
  }
  return response.json();
}
function messageFor(error) { return errorEs[error.message] || error.message || 'Ha ocurrido un error. Vuelve a intentarlo.'; }
function showError(error) { $('error').textContent = messageFor(error); $('error').hidden = false; }
function clearError() { $('error').hidden = true; $('error').textContent = ''; }
function emptyState(title, copy) {
  const box = el('div', undefined, 'empty-state');
  box.append(el('h3', title), el('p', copy));
  return box;
}
function setTab(tab, scroll = true) {
  if (!$(tab) || !$(tab).classList.contains('tab')) return;
  state.activeTab = tab;
  document.querySelectorAll('.tab').forEach(section => { section.hidden = section.id !== tab; });
  document.querySelectorAll('.main-nav button').forEach(button => {
    const active = button.dataset.tab === tab;
    button.classList.toggle('active', active);
    if (active) button.setAttribute('aria-current', 'page');
    else button.removeAttribute('aria-current');
  });
  if (scroll) window.scrollTo({top:0, behavior:'smooth'});
  if (tab === 'analytics') loadActivity();
  if (tab === 'play' && !state.currentPuzzle) loadPuzzle();
}
function metric(label, value) {
  const node = el('div', undefined, 'metric');
  node.append(el('b', fmt(value)), el('small', label));
  return node;
}
function bars(target, rows, label, value, rowClass = '') {
  target.replaceChildren();
  if (!rows.length) { target.append(el('p', 'Todavía no hay datos publicados para esta vista.', 'loading-note')); return; }
  const max = Math.max(1, ...rows.map(row => Number(value(row)) || 0));
  for (const data of rows) {
    const row = el('div', undefined, `bar-row ${rowClass}`.trim());
    const track = el('div', undefined, 'track');
    const bar = el('div', undefined, 'bar');
    const count = Number(value(data)) || 0;
    bar.style.width = `${Math.max(0, Math.min(100, 100 * count / max))}%`;
    track.append(bar);
    row.append(el('span', label(data), 'bar-label'), track, el('strong', fmt(count)));
    target.append(row);
  }
}
function pair(target, label, value) {
  const row = el('div', undefined, 'quality-row');
  row.append(el('span', label), el('strong', String(value)));
  target.append(row);
}
function renderSummary(summary) {
  state.summary = summary;
  const total = summary.gold?.lexicon_entries || 0;
  const isDemo = summary.mode === 'demo';
  $('mode').textContent = isDemo ? 'Datos de demostración' : 'Datos históricos reales';
  $('mode').classList.toggle('demo', isDemo);
  $('home-data-source').textContent = isDemo ? 'Muestra sintética · no representa el corpus real' : 'Fuente histórica · versión publicada';
  $('stats').replaceChildren(
    metric('Entradas del diccionario en Gold', total),
    metric('Palabras distintas', summary.gold?.distinct_words),
    metric('Coincidencias con la frecuencia del corpus', summary.gold?.frequency_matches),
    metric('Acepciones duplicadas eliminadas', summary.silver?.duplicate_senses_removed)
  );
  $('export-note').textContent = `Explorador: ${fmt(summary.exported_entries)} de ${fmt(total)} entradas Gold`;
  bars($('pos-chart'), (summary.pos || []).slice(0, 10), row => posEs[row.upos] || row.upos || 'Sin categoría', row => row.entries);
  bars($('cefr-chart'), summary.cefr_distribution || [], row => row.cefr_group === 'unknown' ? 'Sin nivel estimado' : row.cefr_group || 'Sin nivel estimado', row => row.entries, 'cefr-row');
  const quality = $('quality');
  quality.replaceChildren();
  pair(quality, 'Registros del diccionario en Bronze', fmt(summary.bronze?.dictionary_rows));
  pair(quality, 'Entradas rechazadas', fmt(summary.silver?.entry_rejects));
  pair(quality, 'Entradas sin acepciones válidas', fmt(summary.silver?.discarded_dictionary_entries));
  if (summary.bronze?.dictionary_rows && summary.silver?.discarded_dictionary_entries != null) pair(quality, 'Entradas del diccionario descartadas', `${(100 * summary.silver.discarded_dictionary_entries / summary.bronze.dictionary_rows).toFixed(1)}%`);
  pair(quality, 'Acepciones rechazadas', fmt(summary.silver?.sense_rejects));
  pair(quality, 'Acepciones válidas distintas', fmt(summary.silver?.valid_senses));
  pair(quality, 'Registros de frecuencia rechazados', fmt(summary.silver?.frequency_rejects));
  pair(quality, 'Cobertura de frecuencia', total ? `${(100 * (summary.gold?.frequency_matches || 0) / total).toFixed(1)}%` : '—');
  pair(quality, 'Versión histórica', summary.source_manifest?.downloaded_at?.slice(0, 10) || '—');
}
async function loadSummary() {
  try { renderSummary(await api('/api/summary')); clearError(); }
  catch (error) {
    $('mode').textContent = 'Datos no disponibles';
    $('stats').replaceChildren(emptyState('Sin indicadores por ahora', messageFor(error)));
    $('pos-chart').replaceChildren(el('p', 'No se pudieron cargar las categorías.', 'loading-note'));
    $('cefr-chart').replaceChildren(el('p', 'No se pudieron cargar los niveles.', 'loading-note'));
    $('quality').replaceChildren(el('p', 'No se pudo cargar la calidad de datos.', 'loading-note'));
    showError(error);
  }
}
function renderWords(words) {
  const target = $('words');
  target.replaceChildren();
  if (!words.length) {
    target.append(emptyState('No encontramos palabras', 'Prueba con otro comienzo o cambia la categoría gramatical.'));
    return;
  }
  for (const word of words) {
    const card = el('article', undefined, 'word');
    const tags = el('div', undefined, 'word-tags');
    tags.append(el('span', posEs[word.upos] || posEs[word.pos] || word.pos || 'Sin categoría', 'tag'));
    if (word.cefr && word.cefr !== 'unknown') tags.append(el('span', `MCER estimado · ${word.cefr}`, 'tag cefr'));
    else tags.append(el('span', 'Sin nivel MCER estimado', 'tag cefr-unknown'));
    const definitions = el('div', undefined, 'definitions');
    for (const definition of word.definitions || []) definitions.append(el('p', definition));
    if (!definitions.childElementCount) definitions.append(el('p', 'No hay definiciones publicadas para esta entrada.'));
    const foot = el('div', undefined, 'word-foot');
    foot.append(el('span', `Frecuencia del corpus: ${fmt(word.corpus_count)} · Posición: ${fmt(word.rank)} · ${fmt(word.sense_count)} acepción(es)`));
    if (state.summary?.mode === 'real') {
      const source = el('a', 'Ver fuente en Wikcionario');
      source.href = 'https://en.wiktionary.org/wiki/' + encodeURIComponent(word.word);
      source.target = '_blank';
      source.rel = 'noopener';
      foot.append(source);
    }
    card.append(el('h3', word.word), tags, definitions, foot);
    target.append(card);
  }
}
async function loadWords() {
  const request = ++state.wordsRequest;
  $('words').setAttribute('aria-busy', 'true');
  $('words').replaceChildren(el('p', 'Buscando palabras…', 'loading-note'));
  $('results-status').textContent = 'Cargando resultados…';
  $('prev').disabled = true;
  $('next').disabled = true;
  const params = new URLSearchParams({q:$('q').value, pos:$('pos').value, offset:String(state.offset), limit:'30'});
  try {
    const result = await api('/api/words?' + params);
    if (request !== state.wordsRequest) return;
    state.lastCount = result.results.length;
    renderWords(result.results);
    $('results-status').textContent = result.results.length ? `${fmt(result.results.length)} entradas en esta página` : 'Sin resultados para esta búsqueda';
    $('page-label').textContent = `Página ${Math.floor(state.offset / 30) + 1}`;
    $('prev').disabled = state.offset === 0;
    $('next').disabled = state.lastCount < 30 || state.offset >= 49980;
    clearError();
  } catch (error) {
    if (request !== state.wordsRequest) return;
    $('words').replaceChildren(emptyState('No pudimos cargar las palabras', messageFor(error)));
    $('results-status').textContent = 'Error al cargar resultados';
    $('page-label').textContent = '';
    showError(error);
  } finally {
    if (request === state.wordsRequest) $('words').setAttribute('aria-busy', 'false');
  }
}
function renderActivity(activity) {
  const demo = activity.mode === 'demo';
  $('live-note').textContent = demo ? 'Eventos sintéticos' : 'Eventos editoriales publicados';
  $('live-note').classList.toggle('demo', demo);
  $('activity-status').textContent = `Eventos únicos: ${fmt(activity.metrics?.unique_events ?? 0)} · productor: ${statusEs[activity.producer?.status] || activity.producer?.status || 'sin iniciar'} · captura: ${activity.producer?.updated_at || '—'} · última publicación: ${activity.updated_at || '—'}`;
  const windows = (activity.windows || []).slice(-12);
  const chart = $('activity-chart');
  chart.replaceChildren();
  if (!windows.length) {
    chart.append(el('p', 'Todavía no hay intervalos con eventos publicados.', 'loading-note'));
  } else {
    const max = Math.max(1, ...windows.map(row => Number(row.events) || 0));
    for (const row of windows) {
      const column = el('div', undefined, 'activity-column');
      const count = Number(row.events) || 0;
      const bar = el('div', undefined, 'activity-bar');
      bar.style.height = `${Math.max(2, 125 * count / max)}px`;
      column.title = `${row.window_start || 'Intervalo'} UTC: ${fmt(count)} eventos`;
      column.append(el('strong', fmt(count)), bar, el('small', (row.window_start || '').slice(11, 16)));
      chart.append(column);
    }
  }
  bars($('top-pages'), activity.top_pages || [], row => row.title, row => row.count);
  const latest = $('latest');
  latest.replaceChildren();
  for (const row of (activity.latest || []).slice(0, 10)) {
    const line = el('div', undefined, 'change-row');
    line.append(el('span', row.title), el('span', `${eventEs[row.event_type] || row.event_type} · ${(row.event_at || '').slice(11, 19)}${row.bot ? ' · bot' : ''} UTC`));
    latest.append(line);
  }
  if (!latest.childElementCount) latest.append(el('p', 'Todavía no se han recibido eventos. Inicia el productor y el orquestador.', 'loading-note'));
}
async function loadActivity() {
  $('activity-status').textContent = 'Actualizando actividad editorial…';
  try { renderActivity(await api('/api/activity')); clearError(); }
  catch (error) { $('activity-status').textContent = `No se pudo actualizar la actividad. ${messageFor(error)}`; showError(error); }
}
function sameCells(a, b) { return JSON.stringify(a) === JSON.stringify(b); }
function cell(row, column) { return $(`cell-${row}-${column}`); }
function updateCounter() {
  const total = state.currentPuzzle?.words.length || 0;
  $('game-counter').textContent = `${state.found.size} de ${total} encontradas`;
  const complete = total > 0 && state.found.size === total;
  $('puzzle-status').classList.toggle('complete', complete);
  $('puzzle-status').textContent = complete ? '¡Partida completada! Encontraste todas las palabras.' : `${state.found.size} de ${total} palabras encontradas`;
}
function choose(row, column) {
  if (!state.currentPuzzle) return;
  if (!state.first) {
    state.first = [row, column];
    cell(row, column).classList.add('selected');
    $('puzzle-status').textContent = 'Ahora selecciona la última letra.';
    return;
  }
  const start = state.first;
  cell(...start).classList.remove('selected');
  state.first = null;
  const dr = row - start[0], dc = column - start[1];
  if (dr !== 0 && dc !== 0 && Math.abs(dr) !== Math.abs(dc)) {
    $('puzzle-status').textContent = 'Selecciona una línea recta: horizontal, vertical o diagonal.';
    return;
  }
  const steps = Math.max(Math.abs(dr), Math.abs(dc));
  const selected = Array.from({length:steps + 1}, (_, index) => [start[0] + index * Math.sign(dr), start[1] + index * Math.sign(dc)]);
  const matched = state.currentPuzzle.placements.find(place => sameCells(place.cells, selected) || sameCells(place.cells, [...selected].reverse()));
  if (!matched) { $('puzzle-status').textContent = 'Esa selección no coincide. Prueba con otra palabra.'; return; }
  if (state.found.has(matched.word)) { $('puzzle-status').textContent = 'Esa palabra ya está encontrada.'; return; }
  state.found.add(matched.word);
  for (const [r, c] of matched.cells) cell(r, c).classList.add('found');
  for (const node of $('word-list').children) if (node.textContent === matched.word) node.classList.add('word-found');
  updateCounter();
}
async function loadPuzzle() {
  const button = $('new-puzzle');
  button.disabled = true;
  $('grid').setAttribute('aria-busy', 'true');
  $('puzzle-status').textContent = 'Preparando una nueva partida…';
  try {
    const puzzle = await api('/api/puzzle?' + new URLSearchParams({theme:$('theme').value}));
    state.currentPuzzle = puzzle;
    state.first = null;
    state.found.clear();
    const grid = $('grid');
    grid.replaceChildren();
    grid.style.gridTemplateColumns = `repeat(${puzzle.size}, minmax(0, 1fr))`;
    puzzle.grid.forEach((letters, row) => letters.forEach((letter, column) => {
      const button = el('button', letter);
      button.id = `cell-${row}-${column}`;
      button.type = 'button';
      button.setAttribute('aria-label', `${letter}, fila ${row + 1}, columna ${column + 1}`);
      button.onclick = () => choose(row, column);
      grid.append(button);
    }));
    $('theme-title').textContent = themeEs[puzzle.theme] || puzzle.theme;
    $('word-list').replaceChildren(...puzzle.words.map(word => el('span', word)));
    updateCounter();
    clearError();
  } catch (error) {
    $('puzzle-status').textContent = messageFor(error);
    showError(error);
  } finally {
    button.disabled = false;
    $('grid').setAttribute('aria-busy', 'false');
  }
}

document.querySelectorAll('[data-tab]').forEach(button => {
  button.addEventListener('click', () => setTab(button.dataset.tab));
});
$('home-search').addEventListener('submit', event => {
  event.preventDefault();
  $('q').value = $('home-q').value.trim();
  state.offset = 0;
  setTab('explore');
  loadWords();
});
$('search-form').addEventListener('submit', event => { event.preventDefault(); state.offset = 0; loadWords(); });
$('pos').addEventListener('change', () => { state.offset = 0; loadWords(); });
$('prev').addEventListener('click', () => { state.offset = Math.max(0, state.offset - 30); loadWords(); });
$('next').addEventListener('click', () => { state.offset += 30; loadWords(); });
$('new-puzzle').addEventListener('click', loadPuzzle);
$('refresh').addEventListener('click', async () => {
  const button = $('refresh');
  button.disabled = true;
  button.setAttribute('aria-busy', 'true');
  try { await loadSummary(); await loadActivity(); }
  finally { button.disabled = false; button.removeAttribute('aria-busy'); }
});
setInterval(() => { if (state.activeTab === 'analytics') loadActivity(); }, 30000);
loadSummary().then(loadWords);
