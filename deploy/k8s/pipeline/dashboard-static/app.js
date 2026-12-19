const $ = id => document.getElementById(id);
const svgNS = 'http://www.w3.org/2000/svg';
const WINDOW = 300;
// Collector's default OpenSky box (BoundingBox in ingestion/opensky.py); keep the two in step.
const COLLECTION_BOX = {south: 8, north: 24, west: 98, east: 118};
const CLASSES = [
  {min: 1, max: 1, label: '1 máy bay', fill: 'var(--t1)'},
  {min: 2, max: 2, label: '2 máy bay', fill: 'var(--t2)'},
  {min: 3, max: 4, label: '3–4 máy bay', fill: 'var(--t3)'},
  {min: 5, max: 6, label: '5–6 máy bay', fill: 'var(--t4)'},
  {min: 7, max: Infinity, label: '7 máy bay trở lên', fill: 'var(--t5)', dark: true},
];
let current;
let windows = [];

const nf = new Intl.NumberFormat('vi-VN');
const fullTime = s => new Date(s * 1000).toLocaleString('vi-VN');
const clock = s => new Date(s * 1000).toLocaleTimeString('vi-VN', {hour: '2-digit', minute: '2-digit'});
const dayClock = s => new Date(s * 1000).toLocaleString('vi-VN', {hour: '2-digit', minute: '2-digit', day: '2-digit', month: '2-digit'});
const classOf = n => CLASSES.find(c => n >= c.min && n <= c.max);

function el(tag, attrs = {}, text) {
  const node = document.createElementNS(svgNS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === 'fill' && String(v).startsWith('var(')) node.style.fill = v; else node.setAttribute(k, v);
  }
  if (text !== undefined) node.textContent = text;
  return node;
}

/* ---------- legend ---------- */
function renderLegend() {
  const items = CLASSES.map(c => {
    const li = document.createElement('li');
    const sw = document.createElement('span'); sw.style.background = c.fill;
    li.append(sw, c.label);
    return li;
  });
  const none = document.createElement('li'); none.className = 'none';
  none.append(document.createElement('span'), 'Không có kết quả được xuất');
  $('legend').replaceChildren(...items, none);
}

/* ---------- map plate ---------- */
function renderMap() {
  const svg = $('map'); svg.replaceChildren();
  const all = current?.cells ?? [];
  const selected = Number($('window').value);
  const cells = all.filter(r => r.window_start === selected);
  if (!all.length) {
    svg.setAttribute('width', 260); svg.setAttribute('height', 120); svg.setAttribute('viewBox', '0 0 260 120');
    svg.append(el('text', {x: 0, y: 30, class: 'empty-msg'}, 'Chưa có cửa sổ đã chốt'));
    svg.append(el('text', {x: 0, y: 52, class: 'empty-msg'}, 'trong khoảng thời gian chọn.'));
    $('map-note').textContent = 'Chọn khoảng thời gian dài hơn hoặc chờ batch tiếp theo.';
    return;
  }
  // Always draw the whole collection box, so the frame never changes with traffic or range.
  // Widen only if a cell falls outside it (a point exactly on the north/east edge).
  const west = Math.min(COLLECTION_BOX.west, ...all.map(r => r.cell_lon_min));
  const east = Math.max(COLLECTION_BOX.east, ...all.map(r => r.cell_lon_min + 1));
  const south = Math.min(COLLECTION_BOX.south, ...all.map(r => r.cell_lat_min));
  const north = Math.max(COLLECTION_BOX.north, ...all.map(r => r.cell_lat_min + 1));
  const cols = east - west, rows = north - south;
  // Size cells to the room the plate has: keep ~19rem for the side panel when there is space for it beside the map.
  const room = svg.parentElement.clientWidth || 900;
  const width = room - (room >= 900 ? 340 : 0) - 64;
  const step = Math.max(22, Math.min(56, Math.floor(600 / rows), Math.floor(width / cols)));
  const L = 48, T = 26, W = cols * step, H = rows * step;
  svg.setAttribute('width', L + W + 16); svg.setAttribute('height', T + H + 30);
  svg.setAttribute('viewBox', `0 0 ${L + W + 16} ${T + H + 30}`);

  svg.append(el('rect', {x: L, y: T, width: W, height: H, class: 'sea'}));
  for (let i = 0; i <= cols; i++) {
    const x = L + i * step;
    if (i > 0 && i < cols) svg.append(el('line', {x1: x, x2: x, y1: T, y2: T + H, class: 'grat'}));
    svg.append(el('line', {x1: x, x2: x, y1: T - 6, y2: T, class: 'tick'}));
    svg.append(el('line', {x1: x, x2: x, y1: T + H, y2: T + H + 6, class: 'tick'}));
    // A "109°Đ" label is ~40px wide; skip every other one when cells are narrower.
    if ((west + i) % (step < 44 ? 2 : 1) === 0)
      svg.append(el('text', {x, y: T + H + 22, class: 'deg', 'text-anchor': 'middle'}, `${west + i}°Đ`));
  }
  const every = rows > 14 ? 2 : 1;
  for (let j = 0; j <= rows; j++) {
    const y = T + j * step;
    if (j > 0 && j < rows) svg.append(el('line', {x1: L, x2: L + W, y1: y, y2: y, class: 'grat'}));
    svg.append(el('line', {x1: L - 6, x2: L, y1: y, y2: y, class: 'tick'}));
    if ((north - j) % every === 0) svg.append(el('text', {x: L - 10, y: y + 4, class: 'deg', 'text-anchor': 'end'}, `${north - j}°B`));
  }

  // One outline drawn above every cell and label; moving the cell itself would cover its count.
  const pick = el('rect', {width: step, height: step, class: 'pick', visibility: 'hidden'});
  let active = null;
  const show = (node, cell) => {
    active?.classList.remove('on'); active = node; node.classList.add('on');
    pick.setAttribute('x', node.getAttribute('x')); pick.setAttribute('y', node.getAttribute('y'));
    pick.setAttribute('visibility', 'visible');
    const note = $('map-note'); note.replaceChildren();
    const big = document.createElement('strong'); big.textContent = cell.distinct_aircraft;
    note.append(big, `máy bay trong ô ${cell.cell_lat_min}–${cell.cell_lat_min + 1}°B, ${cell.cell_lon_min}–${cell.cell_lon_min + 1}°Đ`);
  };
  const sorted = [...cells].sort((a, b) => b.distinct_aircraft - a.distinct_aircraft);
  for (const cell of cells) {
    const cls = classOf(cell.distinct_aircraft);
    const x = L + (cell.cell_lon_min - west) * step, y = T + (north - cell.cell_lat_min - 1) * step;
    const rect = el('rect', {x, y, width: step, height: step, class: 'cell', fill: cls.fill, tabindex: 0,
      'aria-label': `${cell.cell_lat_min}°B ${cell.cell_lon_min}°Đ: ${cell.distinct_aircraft} máy bay`});
    rect.addEventListener('mouseenter', () => show(rect, cell));
    rect.addEventListener('focus', () => show(rect, cell));
    rect.addEventListener('click', () => show(rect, cell));
    svg.append(rect);
    if (step >= 26) svg.append(el('text', {x: x + step / 2, y: y + step / 2, class: 'count', fill: cls.dark ? '#fff' : 'var(--ink)'}, cell.distinct_aircraft));
    if (cell === sorted[0]) show(rect, cell);
  }
  svg.append(el('rect', {x: L, y: T, width: W, height: H, class: 'frame'}), pick);
  if (!cells.length) $('map-note').textContent = 'Cửa sổ này không có ô nào có máy bay.';
  const i = windows.indexOf(selected);
  $('window-prev').disabled = i < 0 || i >= windows.length - 1;
  $('window-next').disabled = i <= 0;
}

function showWindowOnMap(windowStart) {
  $('window').value = windowStart;
  renderMap();
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  document.querySelector('.plate').scrollIntoView({behavior: still ? 'auto' : 'smooth', block: 'start'});
}

/* ---------- time chart ---------- */
function renderChart() {
  const svg = $('chart'); svg.replaceChildren();
  const rows = current?.windows ?? [];
  const W = Math.max(260, svg.clientWidth || 800), H = Math.max(300, svg.clientHeight || 300);
  svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
  if (!rows.length) { svg.append(el('text', {x: 0, y: 30}, 'Chưa có observation trong khoảng chọn.')); return; }
  const defs = el('defs');
  const pat = el('pattern', {id: 'hatch', width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)'});
  pat.append(el('rect', {width: 6, height: 6, fill: '#fff'}), el('rect', {width: 3, height: 6, fill: 'var(--t3)'}));
  defs.append(pat); svg.append(defs);

  const L = 40, R = 8, T = 18, B = 34, plotW = W - L - R, plotH = H - T - B;
  const hours = Number($('range').value);
  const end = Math.max(rows.at(-1).window_start + WINDOW, current.latest_snapshot ?? 0);
  const start = Math.min(rows[0].window_start, end - hours * 3600);
  const peak = Math.max(1, ...rows.map(r => r.distinct_aircraft));
  const top = Math.max(4, Math.ceil(peak / 4) * 4);
  const xOf = t => L + (t - start) / (end - start) * plotW;
  for (let i = 0; i <= 4; i++) {
    const y = T + plotH - i * plotH / 4;
    svg.append(el('line', {x1: L, x2: W - R, y1: y, y2: y, class: 'grat'}));
    svg.append(el('text', {x: L - 8, y: y + 4, 'text-anchor': 'end'}, top * i / 4));
  }
  const bw = Math.max(1, WINDOW / (end - start) * plotW - (hours <= 6 ? 2 : 0.5));
  const peakRow = rows.reduce((a, b) => (b.distinct_aircraft > a.distinct_aircraft ? b : a));
  for (const row of rows) {
    const h = row.distinct_aircraft / top * plotH;
    const open = row.density_source !== 'batch';
    const rect = el('rect', {x: xOf(row.window_start), y: T + plotH - h, width: bw, height: h, class: open ? 'bar open' : 'bar'});
    rect.append(el('title', {}, `${fullTime(row.window_start)} · ${row.distinct_aircraft} máy bay · ${row.observations} observation${open ? ' · chưa chốt' : ''}`));
    svg.append(rect);
    if (!open && windows.includes(row.window_start)) {
      // Bars are ~4px wide at 24h, so each closed window gets a full-height, slot-wide hit area.
      const slot = WINDOW / (end - start) * plotW;
      const hit = el('rect', {x: xOf(row.window_start), y: T, width: slot, height: plotH, class: 'hit'});
      hit.append(el('title', {}, `${fullTime(row.window_start)} · ${row.distinct_aircraft} máy bay · bấm để xem trên bản đồ`));
      hit.addEventListener('click', () => showWindowOnMap(row.window_start));
      svg.append(hit);
    }
  }
  const px = xOf(peakRow.window_start) + bw / 2;
  svg.append(el('text', {x: Math.min(px, W - R - 60), y: T + plotH - peakRow.distinct_aircraft / top * plotH - 6, class: 'peak', 'text-anchor': 'middle'}, `đỉnh ${peakRow.distinct_aircraft}`));
  svg.append(el('line', {x1: L, x2: W - R, y1: T + plotH, y2: T + plotH, class: 'axis'}));
  const ticks = W < 560 ? 3 : 6;
  for (let i = 0; i <= ticks; i++) {
    const t = start + (end - start) * i / ticks, x = xOf(t);
    svg.append(el('line', {x1: x, x2: x, y1: T + plotH, y2: T + plotH + 5, class: 'axis'}));
    svg.append(el('text', {x, y: H - 10, 'text-anchor': i === 0 ? 'start' : i === ticks ? 'end' : 'middle'}, hours >= 24 && i === 0 ? dayClock(t) : clock(t)));
  }
}

/* ---------- statistics ---------- */
function stat(label, value, unit, why, extra = '') {
  const div = document.createElement('div'); if (extra) div.className = extra;
  const dt = document.createElement('dt'); dt.textContent = label;
  const dd = document.createElement('dd');
  const fig = document.createElement('span'); fig.className = 'figure'; fig.textContent = value;
  if (unit) { const u = document.createElement('small'); u.textContent = unit; fig.append(u); }
  const w = document.createElement('span'); w.className = 'why'; w.textContent = why;
  dd.append(fig, w); div.append(dt, dd);
  return div;
}
function renderStats() {
  const s = current.summary, n = s.observations;
  const pct = x => (n ? (100 * x / n).toLocaleString('vi-VN', {maximumFractionDigits: 1}) : '—');
  $('metrics').replaceChildren(
    stat('Observations', nf.format(n), '', `${nf.format(current.windows.length)} cửa sổ 5 phút có dữ liệu`),
    stat('Đỉnh máy bay / 5 phút', s.peak_window_aircraft ?? '—', '', 'ICAO24 duy nhất trên toàn vùng'),
    stat('Có tọa độ', pct(s.with_position), n ? '%' : '', `${nf.format(s.with_position)} / ${nf.format(n)} observation`),
    stat('Vị trí cũ > 15 giây', pct(s.stale_positions), n ? '%' : '', `${nf.format(s.stale_positions)} observation`),
  );
}

/* ---------- status stamp ---------- */
function renderStamp() {
  const stamp = $('status'); stamp.className = 'stamp'; stamp.replaceChildren();
  const latest = current.latest_snapshot;
  if (!latest) { stamp.textContent = 'Chưa có dữ liệu nguồn'; stamp.classList.add('stale'); return; }
  const age = Math.max(0, Math.floor(Date.now() / 1000 - latest));
  const minutes = Math.floor(age / 60);
  stamp.append(`Snapshot ${clock(latest)} · ${minutes ? `${minutes} phút trước` : 'vừa xong'}`);
  const sub = document.createElement('small');
  sub.textContent = age > 300 ? 'Dữ liệu chưa cập nhật gần đây' : `Kiểm tra lúc ${clock(current.checked_at ?? current.generated_at)}`;
  stamp.append(sub);
  if (age > 300) stamp.classList.add('stale');
  $('freshness').textContent = current.checked_at
    ? `Serving kiểm tra lúc ${fullTime(current.checked_at)} · công bố lúc ${fullTime(current.published_at)}.`
    : `Bản xuất lúc ${fullTime(current.generated_at)}.`;
}

/* ---------- load ---------- */
async function load() {
  $('refresh').disabled = true;
  try {
    const params = new URLSearchParams();
    if ($('scope').value) params.set('scope', $('scope').value);
    params.set('hours', $('range').value);
    const response = await fetch('/api/overview?' + params);
    if (!response.ok) throw new Error(`Không đọc được dữ liệu (HTTP ${response.status}). Kiểm tra port-forward hoặc dịch vụ API.`);
    const previousGeneration = current?.generation;
    const keepWindow = Number($('window').value);
    current = await response.json();
    if (previousGeneration && previousGeneration !== current.generation) clearMovement();
    $('scope').replaceChildren(...current.scopes.map((scope, i) => new Option(`Vùng quan sát ${i + 1}`, scope)));
    $('scope').value = current.scope;
    windows = [...new Set(current.cells.map(r => r.window_start))].sort((a, b) => b - a);
    $('window').replaceChildren(...windows.map(t => new Option(dayClock(t), t)));
    if (windows.includes(keepWindow) && keepWindow !== windows[1]) $('window').value = keepWindow;
    renderStamp(); renderStats(); renderMap(); renderChart();
  } catch (error) {
    const stamp = $('status'); stamp.className = 'stamp error'; stamp.textContent = error.message;
  } finally {
    $('refresh').disabled = false;
  }
}
function clearMovement() {
  $('movement-rows').replaceChildren();
  $('movement-status').textContent = 'Bộ lọc hoặc dữ liệu đã thay đổi. Tra cứu lại máy bay để xem kết quả tương ứng.';
}
function stepWindow(delta) {
  const i = windows.indexOf(Number($('window').value)) + delta;
  if (i >= 0 && i < windows.length) { $('window').value = windows[i]; renderMap(); }
}

$('refresh').addEventListener('click', load);
$('scope').addEventListener('change', () => { clearMovement(); load(); });
$('range').addEventListener('change', () => { clearMovement(); load(); });
$('window').addEventListener('change', renderMap);
$('window-prev').addEventListener('click', () => stepWindow(1));
$('window-next').addEventListener('click', () => stepWindow(-1));
let resizeTimer;
window.addEventListener('resize', () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => { if (current) { renderMap(); renderChart(); } }, 120); });
renderLegend();
$('metrics').replaceChildren(...['Observations', 'Đỉnh máy bay / 5 phút', 'Có tọa độ', 'Vị trí cũ > 15 giây'].map(l => stat(l, '—', '', 'Đang đọc…', 'loading')));
load();
setInterval(() => { if (!document.hidden && !$('refresh').disabled) load(); }, 30000);

$('aircraft-form').addEventListener('submit', async event => {
  event.preventDefault();
  const button = event.submitter; if (button) button.disabled = true;
  $('movement-status').textContent = 'Đang tra cứu…';
  const params = new URLSearchParams({icao24: $('icao24').value.toLowerCase(), scope: $('scope').value, hours: $('range').value});
  try {
    const response = await fetch('/api/movement?' + params);
    if (!response.ok) throw new Error('Chưa có dịch vụ truy vấn chuyển động, hoặc mã ICAO24 không hợp lệ.');
    const result = await response.json();
    $('movement-rows').replaceChildren(...result.rows.map(row => {
      const tr = document.createElement('tr');
      const cells = [
        [fullTime(row.time_position)],
        [row.elapsed_seconds ?? '—', 'num'],
        [row.observed_speed_mps?.toLocaleString('vi-VN', {minimumFractionDigits: 1, maximumFractionDigits: 1}) ?? '—', 'num'],
        [row.altitude_change_m?.toLocaleString('vi-VN', {minimumFractionDigits: 1, maximumFractionDigits: 1, signDisplay: 'exceptZero'}) ?? '—', 'num'],
        [row.observation_gap ? 'Có' : 'Không', row.observation_gap ? 'gap' : ''],
      ];
      for (const [value, cls] of cells) { const td = document.createElement('td'); td.textContent = value; if (cls) td.className = cls; tr.append(td); }
      return tr;
    }));
    $('movement-status').textContent = !result.analytics_run ? 'Chưa có batch analytics hoàn tất.'
      : !result.rows.length ? `Không có vị trí nào của ${params.get('icao24')} trong khoảng chọn.`
      : `${nf.format(result.rows.length)} vị trí quan sát từ batch đã hoàn tất.${result.has_more ? ' Đang hiện trang đầu; API hỗ trợ offset/limit.' : ''} Dữ liệu batch có thể cũ hơn streaming.`;
  } catch (error) {
    $('movement-rows').replaceChildren(); $('movement-status').textContent = error.message;
  } finally { if (button) button.disabled = false; }
});
