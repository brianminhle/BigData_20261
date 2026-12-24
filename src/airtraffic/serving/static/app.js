const $ = id => document.getElementById(id);
const svgNS = 'http://www.w3.org/2000/svg';
const WINDOW = 300;
// Collector's default OpenSky box (BoundingBox in ingestion/opensky.py); keep the two in step.
const COLLECTION_BOX = {south: -90, north: 90, west: -180, east: 180};
// Stable identifiers from processing.states.scope_id_for for the three deployed boxes.
const boxes = {
  '18f1318b1b2cc206': COLLECTION_BOX,
  '81bee8fd2fa8b21a': {south: 8, north: 24, west: 98, east: 118},
  '66d77bb9d6003db4': {south: 8, north: 24, west: 102, east: 110},
};
const CLASSES = [
  {min: 1, max: 1, label: '1 máy bay', fill: 'var(--t1)'},
  {min: 2, max: 3, label: '2–3 máy bay', fill: 'var(--t2)'},
  {min: 4, max: 9, label: '4–9 máy bay', fill: 'var(--t3)'},
  {min: 10, max: 19, label: '10–19 máy bay', fill: 'var(--t4)'},
  {min: 20, max: Infinity, label: '20 máy bay trở lên', fill: 'var(--t5)', dark: true},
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
    li.append(sw, c.label.split(' ')[0] + (c.max === Infinity ? '+' : ''));
    return li;
  });
  $('legend').replaceChildren(...items);
}

// Plate carrée projection shared with the embedded Natural Earth paths.
const map = $('map');
// The last value is the smallest zoom that shows the label; places without it need a regional zoom.
const places = [
  [-74,40.7,'New York',1], [-118.2,34,'Los Angeles',1], [-87.6,41.9,'Chicago',2], [-84.4,33.7,'Atlanta',3],
  [-99.1,19.4,'Mexico City',2], [-46.6,-23.5,'São Paulo',1], [-0.1,51.5,'London',1], [2.35,48.9,'Paris',4],
  [8.7,50.1,'Frankfurt',4], [-3.7,40.4,'Madrid',3], [29,41,'Istanbul',2], [55.3,25.3,'Dubai',1],
  [72.9,19.1,'Mumbai',2], [77.2,28.6,'Delhi',2], [103.8,1.35,'Singapore',1], [116.4,39.9,'Bắc Kinh',2],
  [121.5,31.2,'Thượng Hải',3], [126.9,37.5,'Seoul',3], [139.7,35.7,'Tokyo',1], [151.2,-33.9,'Sydney',1],
  [28,-26.2,'Johannesburg',1], [31.2,30,'Cairo',2],
  [105.85,21.03,'Hà Nội',1], [108.2,16.06,'Đà Nẵng',5], [106.7,10.78,'TP.HCM',3],
  [100.5,13.75,'Bangkok'], [104.93,11.56,'Phnom Penh'], [102.6,17.97,'Viêng Chăn'],
  [113.26,23.13,'Quảng Châu'], [114.17,22.32,'Hồng Kông',4], [96.16,16.84,'Yangon'],
  [120.98,14.6,'Manila'], [110.35,20.02,'Hải Khẩu'], [109.2,12.24,'Nha Trang'],
  [105.8,10.04,'Cần Thơ'], [98.98,18.79,'Chiang Mai'], [108.32,22.82,'Nam Ninh']
];
// Between 85 N and 50 S: almost no traffic is seen outside.
const HOME = {x:0, y:-1700, zoom:1};
const view = {...HOME};
let unit, activeCell, drag;
function project(lon, lat) { return [lon*100, -lat*100]; }
const MAX_ZOOM = 40, REGIONAL_ZOOM = 9;
function locate(cell) { return project(cell.cell_lon_min+.5, cell.cell_lat_min+.5); }
function region(c) {
  const x = c.cell_lon_min, y = c.cell_lat_min;
  const span = (low, positive, negative) => low >= 0 ? `${low}–${low+1}°${positive}` : `${-low-1}–${-low}°${negative}`;
  return `${span(y,'B','N')} · ${span(x,'Đ','T')}`;
}
function camera() {
  const w = map.clientWidth, h = map.clientHeight;
  if (!w || !h) return;
  unit = Math.max(36000/w, 13500/h)/view.zoom;
  const dx = w*unit/2, dy = h*unit/2;
  view.x = Math.max(-18000, Math.min(18000, view.x));
  view.y = Math.max(-8000, Math.min(6000, view.y));
  map.setAttribute('viewBox', [view.x-dx, view.y-dy, 2*dx, 2*dy].join(' '));
  $('plus').disabled = view.zoom >= MAX_ZOOM;
  $('minus').disabled = view.zoom <= 1;
}
function zoom(factor) {
  view.zoom = Math.max(1, Math.min(MAX_ZOOM, view.zoom*factor));
  renderMap();
}
$('plus').onclick = () => zoom(2);
$('minus').onclick = () => zoom(1/2);
$('home').onclick = () => { Object.assign(view, HOME); renderMap(); };
map.onpointerdown = e => {
  if (e.button || e.target.closest('.bubble')) return;
  map.setPointerCapture(e.pointerId);
  drag = {x:e.clientX, y:e.clientY, cx:view.x, cy:view.y};
};
map.onpointermove = e => {
  if (!drag || !map.hasPointerCapture(e.pointerId)) return;
  view.x = drag.cx - (e.clientX-drag.x)*unit;
  view.y = drag.cy - (e.clientY-drag.y)*unit;
  camera();
};
map.onlostpointercapture = () => { drag = null; };

function renderMap() {
  camera();
  const selected = Number($('window').value);
  const cells = (current?.cells ?? []).filter(c => c.window_start === selected)
    .sort((a,b) => b.distinct_aircraft-a.distinct_aircraft);
  const i = windows.indexOf(selected);
  $('window-prev').disabled = i < 0 || i === windows.length-1;
  $('window-next').disabled = i <= 0;
  $('period').textContent = selected ? dayClock(selected)+' – '+clock(selected+WINDOW)+' · Đã chốt' : 'Chưa có cửa sổ đã chốt';
  $('scrub').max = Math.max(0,windows.length-1);
  $('scrub').value = windows.length-1-i;
  $('scrub').setAttribute('aria-valuetext',$('period').textContent);
  $('play').disabled = $('scrub').disabled = windows.length<2;
  $('latest').disabled = i<=0;
  const summary = current?.windows.find(r=>r.window_start===selected);
  $('total').textContent = summary ? summary.distinct_aircraft+' máy bay toàn vùng · '+cells.length+' ô có dữ liệu' : '';
  const labels = $('labels'), layer = $('traffic'), ranking = $('ranking');
  labels.replaceChildren(); layer.replaceChildren(); ranking.replaceChildren();
  $('map-info').hidden = !cells.length;
  const box = boxes[current?.scope] ?? COLLECTION_BOX;
  const [boxLeft, boxTop] = project(box.west, box.north);
  $('bounds').replaceChildren(...(box === COLLECTION_BOX ? [] : [el('rect',{x:boxLeft,y:boxTop,
    width:(box.east-box.west)*100,height:(box.north-box.south)*100})]));
  // One degree is 100 units: draw plain cells until a cell is wide enough for a bubble with a number.
  const bubbles = 100/unit >= 26;
  // Place labels in free space around the actual city coordinates.
  const obstacles = !bubbles ? [] : cells.map(c => {
    const [x,y] = locate(c);
    return [x/unit-12,y/unit-12,x/unit+12,y/unit+12];
  });
  function label(lon,lat,name,country=false) {
    const [x,y] = project(lon,lat);
    const width = name.length * (country ? 8 : 7);
    if (!country) labels.append(el('circle',{cx:x,cy:y,r:2*unit}));
    const offsets = country ? [[-width/2,0]] : [[6,-4],[-width-6,-4],[6,14],[-width-6,14],[-width/2,28],[-width/2,-18]];
    for (const [dx,dy] of offsets) {
      const left = x/unit+dx, bottom = y/unit+dy;
      if (obstacles.some(([l,t,r,b]) => left<r && left+width>l && bottom>t && bottom-14<b)) continue;
      labels.append(el('text',{x:left*unit,y:bottom*unit,'font-size':(country?10:12)*unit,
        class:country?'country':'city'},name));
      obstacles.push([left,bottom-14,left+width,bottom+2]);
      break;
    }
  }
  for (const [lon,lat,name,from=REGIONAL_ZOOM] of places) if (view.zoom >= from) label(lon,lat,name);
  if (view.zoom >= REGIONAL_ZOOM) for (const place of [[103,15,'THÁI LAN'],[107,18,'VIỆT NAM'],[102,20,'LÀO'],[115,16,'BIỂN ĐÔNG'],[100,23,'MYANMAR'],[109,24.5,'TRUNG QUỐC']]) label(...place,true);
  $('map-note').textContent = 'Chưa có dữ liệu theo ô.';
  function pick(c, center=false) {
    activeCell = region(c);
    $('map-info').textContent = c.distinct_aircraft+' máy bay · '+activeCell;
    for (const node of document.querySelectorAll('[data-region]'))
      node.classList.toggle('active',node.dataset.region === activeCell);
    const [x,y] = locate(c);
    if (center) { view.x=x; view.y=y; view.zoom=Math.max(view.zoom,16); return renderMap(); }
    $('bounds').querySelector('.selected')?.remove();
    $('bounds').append(el('rect',{x:x-50,y:y-50,width:100,height:100,class:'selected'}));
    $('map-note').textContent = c.distinct_aircraft+' máy bay · '+activeCell;
  }
  cells.forEach((c,index) => {
    const n = c.distinct_aircraft, color = classOf(n).fill;
    const [x,y] = locate(c), r = Math.min(45, (4+2*Math.sqrt(n))*unit);
    const g = el('g',{class:'bubble',transform:`translate(${x} ${y})`,tabindex:bubbles ? 0 : -1,role:'button',
      'data-region':region(c),'aria-label':region(c)+' · '+n+' máy bay'});
    g.append(el('title',{},region(c)+' · '+n+' máy bay'));
    if (bubbles) g.append(el('circle',{r:r*1.55,fill:color,opacity:.15}),el('circle',{r,fill:color}));
    else g.append(el('rect',{x:-50,y:-50,width:100,height:100,fill:color}));
    if (bubbles && r/unit >= 9) g.append(el('text',{'font-size':11*unit,y:4*unit,'text-anchor':'middle'},n));
    g.onclick = g.onfocus = g.onmouseenter = () => pick(c);
    g.onkeydown = e => { if (e.key==='Enter') pick(c,true); };
    layer.append(g);
    if (index >= 5) return;
    const btn = document.createElement('button');
    btn.dataset.region = region(c);
    btn.textContent = region(c);
    const count = document.createElement('b'); count.textContent=n;
    const bar = document.createElement('i');
    bar.style.width = 100*n/cells[0].distinct_aircraft+'%';
    bar.style.background = color;
    btn.append(count,bar);
    btn.onclick = () => pick(c,true);
    ranking.append(btn);
  });
  if (cells.length) pick(cells.find(c => region(c)===activeCell) ?? cells[0]);
}

function showWindowOnMap(windowStart) {
  stopReplay();
  selectTime(windowStart);
  const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
  document.querySelector('.plate').scrollIntoView({behavior: still ? 'auto' : 'smooth', block: 'start'});
}

// Keep the actual time spacing, including missing windows within the series.
let inspectTime;
const series = [
  ['Máy bay', r => r.distinct_aircraft],
  ['Lượt quan sát', r => r.observations],
  ['Có tọa độ', r => r.with_position * 100 / Math.max(1,r.observations)],
  ['Vị trí cũ', r => r.stale_positions * 100 / Math.max(1,r.observations)]
];
function renderChart() {
  const svg = $('chart'), rows = current?.windows ?? [];
  svg.replaceChildren();
  svg.onclick = svg.onpointermove = svg.onpointerleave = null;
  $('tip').hidden = true;
  $('inspect').textContent = '';
  $('coverage').textContent = '';
  $('export').disabled = !rows.length;
  $('jump').disabled = true;
  $('jump').textContent = 'Chưa có bản đồ';
  $('cursor').disabled = !rows.length;
  $('cursor').hidden = !rows.length;
  if (!rows.length) {
    $('coverage').textContent = 'Không có dữ liệu trong khoảng chọn. Thử mở rộng thời gian hoặc đổi vùng.';
    return;
  }
  const metric = Number($('series').value);
  const [name, value] = series[metric];
  const fmt = n => n.toLocaleString('vi-VN',{maximumFractionDigits:1}) + (metric>1?'%':'');
  const width = svg.clientWidth, height = svg.clientHeight;
  const left = 46, right = width-14, bottom = height-30;
  svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
  const start = rows[0].window_start, last = rows.at(-1).window_start;
  const slots = (last-start)/WINDOW + 1;
  const step = (right-left)/Math.max(1,slots-1);
  const x = r => slots===1 ? (left+right)/2 : left+(r.window_start-start)/WINDOW*step;
  const peak = Math.max(...rows.map(value));
  const max = metric>1 ? 100 : Math.max(4,Math.ceil(peak/4)*4);
  const y = r => bottom - (bottom-16)*value(r)/max;
  const end = last + WINDOW;
  $('coverage').textContent = dayClock(start)+' → '+dayClock(end)+' · '+rows.length+' / '+Number($('range').value)*12+' mốc 5 phút có dữ liệu'
    + (slots>rows.length?' · Thiếu '+(slots-rows.length)+' mốc giữa kỳ':'');
  const defs = el('defs');
  svg.append(defs);
  for (const [id,color] of [['closed','#32decb'],['open','#ffbd64']]) {
    const gradient = el('linearGradient',{id,x1:0,x2:0,y1:0,y2:1});
    for (const offset of [0,1]) gradient.append(el('stop',{offset,'stop-color':color,'stop-opacity':offset?0.01:0.32}));
    defs.append(gradient);
  }
  for (let i=0;i<=4;i++) {
    const pos = bottom - (bottom-16)*i/4;
    svg.append(el('line',{x1:left,x2:right,y1:pos,y2:pos,class:'grat'}),
      el('text',{x:left-8,y:pos+4,'text-anchor':'end'},fmt(max*i/4)));
  }
  const ticks = Math.min(slots-1,Math.max(2,Math.floor((right-left)/100)));
  for (let i=0;i<=ticks;i++) {
    const t = start + Math.round((slots-1)*i/(ticks||1))*WINDOW;
    svg.append(el('text',{x:x({window_start:t}),y:height-6,'text-anchor':i===ticks?'end':i?'middle':'start'},clock(t)));
  }
  const isOpen = r => r.density_source !== 'batch';
  // Split at gaps and distinguish provisional data from finalized counts.
  function draw(group,open) {
    const color = open?'#ffbd64':'#32decb';
    const d = 'M'+group.map(r=>x(r)+','+y(r)).join(' L');
    svg.append(el('path',{d:d+' V'+bottom+' H'+x(group[0])+' Z',fill:open?'url(#open)':'url(#closed)'}),
      el('path',{d,stroke:color,'stroke-width':2.5,fill:'none','stroke-dasharray':open?'6 4':'none'}));
    if (step<=14 && group.length===1) {
      for (const r of group) svg.append(el('circle',{cx:x(r),cy:y(r),r:3.5,fill:color,stroke:'#101c2e'}));
    }
  }
  // An edge is provisional if either of its endpoints is provisional.
  let group = [rows[0]], provisional = isOpen(rows[0]);
  for (const row of rows.slice(1)) {
    const prev = group.at(-1);
    const gap = row.window_start-prev.window_start !== WINDOW;
    const open = isOpen(row) || isOpen(prev);
    if (gap || open !== provisional) {
      draw(group,provisional);
      group = gap ? [] : [prev];
    }
    provisional = gap ? isOpen(row) : open;
    group.push(row);
  }
  draw(group,provisional);
  if (step>14) {
    for (const r of rows) svg.append(el('circle',{cx:x(r),cy:y(r),r:3.5,fill:isOpen(r)?'#ffbd64':'#32decb',stroke:'#101c2e'}));
  }
  const guide = el('line',{y1:6,y2:bottom,stroke:'#9fbad3','stroke-dasharray':'4 4'});
  const dot = el('circle',{r:5,fill:'#12233a',stroke:'white','stroke-width':2});
  svg.append(guide,dot);
  const slider = $('cursor');
  slider.max = rows.length-1;
  function inspect(i,hover=false) {
    const r = rows[i], t = r.window_start;
    const label = dayClock(t)+' – '+clock(t+WINDOW)+' · '+(isOpen(r)?'Chưa chốt':'Đã chốt');
    guide.setAttribute('x1',x(r)); guide.setAttribute('x2',x(r));
    dot.setAttribute('cx',x(r)); dot.setAttribute('cy',y(r));
    const info = name+' · '+fmt(value(r));
    $('tip').hidden = !hover;
    if (hover) {
      $('tip').textContent = info+'\n'+label;
      $('tip').style.left = Math.max(0,Math.min(width-$('tip').offsetWidth,x(r)+12))+'px';
      $('tip').style.top = (y(r)>90 ? y(r)-72 : y(r)+12)+'px';
      return;
    }
    inspectTime = t;
    slider.value = i;
    slider.setAttribute('aria-valuetext',label+' · '+info);
    $('inspect').textContent = label+'  ·  '+r.distinct_aircraft+' máy bay  ·  '+nf.format(r.observations)+' lượt quan sát'
      + (metric>1 ? '  ·  '+name+' '+fmt(value(r)) : '  ·  '+nf.format(r.stale_positions)+' vị trí cũ');
    $('jump').disabled = !windows.includes(t);
    $('jump').textContent = windows.includes(t)?'Xem trên bản đồ ↑':'Chưa có bản đồ';
  }
  slider.oninput = () => inspect(+slider.value);
  const positions = rows.map(r=>x(r));
  function nearest(e) {
    const pos = e.clientX-svg.getBoundingClientRect().left;
    return positions.reduce((best,v,i)=>Math.abs(v-pos)<Math.abs(positions[best]-pos)?i:best,0);
  }
  svg.onpointermove = e => { if (e.pointerType==='mouse') inspect(nearest(e),true); };
  svg.onpointerleave = () => inspect(+slider.value);
  svg.onclick = e => inspect(nearest(e));
  const index = rows.findIndex(r=>r.window_start===inspectTime);
  inspect(index>=0?index:rows.length-1);
}
$('series').onchange = renderChart;
$('jump').onclick = () => showWindowOnMap(inspectTime);
$('export').onclick = () => {
  const fields = ['window_start','distinct_aircraft','observations','with_position','stale_positions','density_source'];
  const lines = current.windows.map(r=>fields.map(k=>k==='window_start'?new Date(r[k]*1000).toISOString():r[k]).join(','));
  const link = document.createElement('a');
  link.href = URL.createObjectURL(new Blob(['\ufeff'+[fields.join(','),...lines].join('\r\n')],{type:'text/csv;charset=utf-8'}));
  link.download = 'airtraffic-'+current.scope+'-'+current.latest_snapshot+'.csv';
  link.click();
  setTimeout(()=>URL.revokeObjectURL(link.href),1000);
};

let timer;
function stopReplay() {
  clearInterval(timer);
  timer = undefined;
  $('play').textContent = '▶ Phát lại';
}
function selectTime(t) {
  $('window').value = t;
  inspectTime = Number(t);
  renderMap();
  renderChart();
}
$('play').onclick = () => {
  if (timer) return stopReplay();
  if (+$('window').value === windows[0]) selectTime(windows.at(-1));
  $('play').textContent = 'Ⅱ Tạm dừng';
  timer = setInterval(() => {
    const i = windows.indexOf(+$('window').value);
    if (i>0) selectTime(windows[i-1]);
    if (i<=1) stopReplay();
  },1300);
};
$('scrub').oninput = () => { stopReplay(); selectTime(windows.at(-1-Number($('scrub').value))); };
$('latest').onclick = () => { stopReplay(); selectTime(windows[0]); };
$('expand').onclick = () => {
  const large = document.querySelector('.layout').classList.toggle('large');
  $('expand').textContent = large?'Thu gọn':'Mở rộng';
  renderMap();
  document.querySelector('.plate').scrollIntoView({block:'start'});
};
document.addEventListener('keydown',e=>{
  if (e.key==='Escape' && document.querySelector('.layout.large')) $('expand').click();
});
document.addEventListener('visibilitychange',()=>{ if (document.hidden) stopReplay(); });
$('auto').onclick = () => {
  const active = $('auto').getAttribute('aria-pressed')!=='true';
  $('auto').setAttribute('aria-pressed',active);
  $('auto').textContent = active?'Tự động · 30s':'Đã tạm dừng';
  if (active) load();
};

/* ---------- statistics ---------- */
function stat(label, value, unit, why, index) {
  const div = document.createElement('div');
  const dt = document.createElement('dt'); dt.textContent = label;
  const dd = document.createElement('dd');
  const fig = document.createElement('span'); fig.className = 'figure'; fig.textContent = value;
  if (unit) { const u = document.createElement('small'); u.textContent = unit; fig.append(u); }
  const values = current?.windows.slice(-30).map(row => [row.observations, row.distinct_aircraft,
    row.with_position/Math.max(1,row.observations), row.stale_positions/Math.max(1,row.observations)][index]);
  if (values?.length > 1) {
    const low = Math.min(...values), spread = Math.max(...values)-low;
    const line = el('svg',{viewBox:'0 0 90 30',class:'spark','aria-hidden':true});
    line.append(el('polyline',{points:values.map((v,i)=>[i*90/(values.length-1),spread ? 27-24*(v-low)/spread : 15].join(',')).join(' ')}));
    div.append(line);
  }
  const w = document.createElement('span'); w.className = 'why'; w.textContent = why;
  dd.append(fig, w); div.append(dt, dd);
  if (current) {
    div.tabIndex = 0;
    div.setAttribute('role','button');
    div.title = 'Xem biểu đồ · '+label;
    div.onclick = () => {
      $('series').value = [1,0,2,3][index];
      renderChart();
      $('trend').scrollIntoView({block:'start'});
    };
    div.onkeydown = e => { if (e.key==='Enter' || e.key===' ') { e.preventDefault(); div.click(); } };
  }
  return div;
}
function renderStats() {
  const s = current.summary, n = s.observations;
  const pct = x => (n ? (100 * x / n).toLocaleString('vi-VN', {maximumFractionDigits: 1}) : '—');
  $('metrics').replaceChildren(
    stat('Lượt quan sát', nf.format(n), '', `${nf.format(current.windows.length)} cửa sổ 5 phút có dữ liệu`, 0),
    stat('Đỉnh trong 5 phút', s.peak_window_aircraft ?? '—', '', 'Máy bay khác nhau trên toàn vùng', 1),
    stat('Có tọa độ', pct(s.with_position), n ? '%' : '', `${nf.format(s.with_position)} / ${nf.format(n)} lượt quan sát`, 2),
    stat('Vị trí cũ > 15 giây', pct(s.stale_positions), n ? '%' : '', `${nf.format(s.stale_positions)} lượt quan sát`, 3),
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
let request = 0;
async function load() {
  const ticket = ++request;
  $('refresh').disabled = true;
  try {
    const params = new URLSearchParams();
    if ($('scope').value) params.set('scope', $('scope').value);
    params.set('hours', $('range').value);
    const response = await fetch('/api/overview?' + params);
    if (!response.ok) throw new Error(`Không đọc được dữ liệu (HTTP ${response.status}). Kiểm tra port-forward hoặc dịch vụ API.`);
    const result = await response.json();
    if (ticket !== request) return;
    const previousGeneration = current?.generation;
    const keepWindow = Number($('window').value);
    if (current?.scope !== result.scope) { Object.assign(view, HOME); activeCell = null; }
    const follow = keepWindow === windows[0] || current?.scope !== result.scope;
    if (inspectTime === current?.windows.at(-1)?.window_start) inspectTime = undefined;
    if (previousGeneration && previousGeneration === result.generation &&
        current.scope === result.scope && current.hours === params.get('hours') &&
        result.latest_snapshot === current.latest_snapshot) {
      current.checked_at = result.checked_at;
      renderStamp();
      return;
    }
    current = result;
    current.hours = params.get('hours');
    if (previousGeneration && previousGeneration !== current.generation) clearMovement();
    $('scope').replaceChildren(...current.scopes.map((scope, i) => {
      const box = boxes[scope];
      return new Option(box === COLLECTION_BOX ? 'Toàn thế giới' : box ? `Vùng ${box.west}–${box.east}°Đ` : `Vùng quan sát ${i + 1}`, scope);
    }));
    $('scope').value = current.scope;
    windows = [...new Set(current.cells.map(r => r.window_start))].sort((a, b) => b - a);
    $('window').replaceChildren(...windows.map(t => new Option(dayClock(t), t)));
    if (windows.includes(keepWindow) && !follow) $('window').value = keepWindow;
    renderStamp(); renderStats(); renderMap(); renderChart();
  } catch (error) {
    if (ticket !== request) return;
    const stamp = $('status'); stamp.className = 'stamp error';
    stamp.textContent = current ? 'Mất kết nối · đang hiển thị bản lúc '+clock(current.generated_at) : error.message;
    if (current) { $('scope').value = current.scope; $('range').value = current.hours; }
  } finally {
    if (ticket === request) $('refresh').disabled = false;
  }
}
let lookup = 0;
function clearMovement() {
  lookup++;
  $('more').hidden = true;
  $('movement-rows').replaceChildren();
  $('movement-status').textContent = $('icao24').value
    ? 'Dữ liệu đã thay đổi. Tra cứu lại để xem kết quả tương ứng.'
    : 'Nhập 6 ký tự hex để xem các vị trí đã được phân tích.';
}
function stepWindow(delta) {
  const i = windows.indexOf(Number($('window').value)) + delta;
  stopReplay();
  if (i >= 0 && i < windows.length) selectTime(windows[i]);
}

$('refresh').addEventListener('click', load);
$('scope').addEventListener('change', () => { stopReplay(); inspectTime = undefined; clearMovement(); load(); });
$('range').addEventListener('change', () => { stopReplay(); inspectTime = undefined; clearMovement(); load(); });
$('window').addEventListener('change', () => { stopReplay(); selectTime($('window').value); });
$('window-prev').addEventListener('click', () => stepWindow(1));
$('window-next').addEventListener('click', () => stepWindow(-1));
let resizeTimer;
window.addEventListener('resize', () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => { if (current) { renderMap(); renderChart(); } }, 120); });
renderLegend();
$('metrics').replaceChildren(...['Lượt quan sát', 'Đỉnh trong 5 phút', 'Có tọa độ', 'Vị trí cũ > 15 giây'].map(l => stat(l, '—', '', 'Đang đọc…')));
load();
setInterval(() => {
  if (document.hidden || $('refresh').disabled) return;
  if ($('auto').getAttribute('aria-pressed')==='true' && !timer) load();
  else if (current && !$('status').classList.contains('error')) renderStamp();
}, 30000);

$('aircraft-form').addEventListener('submit', async event => {
  event.preventDefault();
  loadMovement(0);
});
$('more').onclick = () => loadMovement($('movement-rows').children.length);
$('icao24').oninput = () => {
  clearMovement();
  $('movement-status').textContent = 'Nhập 6 ký tự hex để tra cứu chuyển động.';
};
async function loadMovement(offset) {
  const ticket = ++lookup;
  const button = $('aircraft-form').querySelector('button');
  button.disabled = true;
  $('more').hidden = true;
  if (!offset) $('movement-rows').replaceChildren();
  $('movement-status').textContent = 'Đang tra cứu…';
  const params = new URLSearchParams({offset,limit:100,icao24: $('icao24').value.toLowerCase(), scope: $('scope').value, hours: $('range').value});
  try {
    const response = await fetch('/api/movement?' + params);
    if (!response.ok) throw new Error('Chưa có dịch vụ truy vấn chuyển động, hoặc mã ICAO24 không hợp lệ.');
    const result = await response.json();
    if (ticket !== lookup) return;
    $('more').hidden = !result.has_more;
    $('movement-rows').append(...result.rows.map(row => {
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
      : `${nf.format(offset+result.rows.length)} vị trí đã phân tích của ${params.get('icao24')}. Kết quả có thể chậm hơn dữ liệu trên bản đồ.`;
  } catch (error) {
    if (ticket !== lookup) return;
    $('movement-rows').replaceChildren(); $('movement-status').textContent = error.message;
  } finally { button.disabled = false; }
}
