'use strict';

/* ==========================================================================
   MicroShop — логика веб-панели
   Панель периодически опрашивает сервисы через API-шлюз (/api/{service}/...)
   и отрисовывает: витрину, заказы, склад, уведомления и мониторинг обмена.
   ========================================================================== */

const $ = (sel, root = document) => root.querySelector(sel);

/* ------------------------------ константы ------------------------------ */

const SERVICE_NAMES = {
  broker: 'Брокер', catalog: 'Каталог', orders: 'Заказы', warehouse: 'Склад', notifications: 'Уведомления', panel: 'Панель',
};
const SERVICE_ORDER = ['broker', 'catalog', 'orders', 'warehouse', 'notifications', 'panel'];
const HEALTH_ORDER = ['broker', 'catalog', 'orders', 'warehouse', 'notifications'];

const ORDER_STATUS = {
  new: { label: 'Новый', cls: 'badge-new' },
  ready: { label: 'Готов к отправке', cls: 'badge-ready' },
  cancelled: { label: 'Отменён', cls: 'badge-cancelled' },
  shipped: { label: 'Отправлен', cls: 'badge-shipped' },
};
const HISTORY_LABEL = { new: 'Создан', ready: 'Готов к отправке', cancelled: 'Отменён', shipped: 'Отправлен' };

const EVENT_LABEL = {
  published: 'Опубликовано',
  delivered: 'Доставлено',
  acked: 'Подтверждено',
  retried: 'Повтор',
  dead: 'В DLQ',
  requeued: 'Возвращено',
  redelivered: 'Передоставлено',
};

const POLL_MS = 1200;

/* ------------------------------- состояние ------------------------------ */

const state = {
  tab: 'shop',
  health: null,
  products: [],
  stock: [],
  cart: {},
  orders: [],
  orderStatuses: {},
  tasks: [],
  notifications: [],
  stats: null,
  events: [],            // новые события первыми
  lastEventId: 0,
  eventsInit: false,
  busy: false,
};

/* ------------------------------- утилиты -------------------------------- */

const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
}[c]));

const moneyFmt = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 2 });
const fmtMoney = (v) => `${moneyFmt.format(Number(v) || 0)} ₽`;

function fmtTime(ts) {
  if (!ts) return '—';
  return new Date(ts * 1000).toLocaleTimeString('ru-RU', { hour12: false });
}

function fmtDateTime(ts) {
  if (!ts) return '—';
  const d = new Date(ts * 1000);
  const now = new Date();
  const sameDay = d.toDateString() === now.toDateString();
  const time = d.toLocaleTimeString('ru-RU', { hour12: false });
  if (sameDay) return `сегодня ${time}`;
  return `${d.toLocaleDateString('ru-RU')} ${time}`;
}

function rkClass(rk) {
  if (!rk) return 'other';
  if (rk.startsWith('order.')) return 'order';
  if (rk.startsWith('stock.')) return 'stock';
  if (rk.startsWith('product.')) return 'product';
  return 'other';
}

async function api(path, options = {}) {
  const res = await fetch(path, { headers: { 'Content-Type': 'application/json' }, ...options });
  let data = null;
  try { data = await res.json(); } catch (_) { data = null; }
  if (!res.ok) {
    let detail = data && data.detail !== undefined ? data.detail : `Ошибка ${res.status}`;
    if (typeof detail !== 'string') detail = JSON.stringify(detail);
    throw new Error(detail);
  }
  return data;
}

function toast(message, type = 'info') {
  const box = $('#toasts');
  const icons = { success: '✅', error: '⚠️', info: 'ℹ️' };
  const el = document.createElement('div');
  el.className = `toast ${type}`;
  el.innerHTML = `<span class="t-ico">${icons[type] || icons.info}</span><span>${esc(message)}</span>`;
  box.appendChild(el);
  while (box.children.length > 4) box.removeChild(box.firstChild);
  setTimeout(() => {
    el.classList.add('hide');
    setTimeout(() => el.remove(), 350);
  }, 4200);
}

const isOnline = (service) => !!(state.health && state.health.services[service] && state.health.services[service].online);

/* -------------------------------- загрузка ------------------------------- */

async function refresh() {
  const jobs = [
    api('/api/health').then((d) => { state.health = d; }).catch(() => {}),
    api('/api/catalog/products').then((d) => { state.products = d; }).catch(() => {}),
    api('/api/warehouse/stock').then((d) => { state.stock = d; }).catch(() => {}),
    api('/api/warehouse/tasks').then((d) => { state.tasks = d; }).catch(() => {}),
    api('/api/orders/orders').then((d) => {
      const prev = state.orderStatuses;
      const next = {};
      for (const o of d) {
        next[o.id] = o.status;
        if (prev[o.id] && prev[o.id] !== o.status) {
          const st = ORDER_STATUS[o.status] || { label: o.status };
          toast(`Заказ №${o.id}: ${st.label.toLowerCase()}`, o.status === 'cancelled' ? 'error' : 'success');
        }
      }
      state.orderStatuses = next;
      state.orders = d;
    }).catch(() => {}),
    api('/api/notifications/notifications').then((d) => { state.notifications = d; }).catch(() => {}),
    api('/api/broker/api/v1/stats').then((d) => { state.stats = d; }).catch(() => {}),
  ];

  const eventsUrl = state.eventsInit
    ? `/api/broker/api/v1/events?after=${state.lastEventId}&limit=200`
    : '/api/broker/api/v1/events?limit=150';

  jobs.push(api(eventsUrl).then((d) => {
    if (!state.eventsInit) {
      state.events = d.events.slice().reverse();
      state.lastEventId = d.last_id;
      state.eventsInit = true;
      return;
    }
    if (d.events.length === 0) {
      if (d.last_id < state.lastEventId) state.lastEventId = 0; // брокер перезапущен с чистой БД
      return;
    }
    state.lastEventId = d.last_id;
    const fresh = d.events.slice().reverse();
    state.events = fresh.concat(state.events).slice(0, 200);
    for (const ev of fresh) {
      if (ev.event === 'dead') {
        toast(`Сообщение "${ev.routing_key}" перемещено в мёртвую очередь`, 'error');
      }
    }
  }).catch(() => {}));

  await Promise.allSettled(jobs);
  render();
}

async function pollLoop() {
  try { await refresh(); } catch (err) { console.error(err); }
  setTimeout(pollLoop, POLL_MS);
}

/* -------------------------------- отрисовка ------------------------------ */

function render() {
  renderHealth();
  renderBadges();
  renderShop();
  renderOrders();
  renderWarehouse();
  renderNotifications();
  renderMonitor();
}

function renderHealth() {
  const pills = [];
  for (const key of HEALTH_ORDER) {
    const online = isOnline(key);
    pills.push(`<span class="health-pill ${online ? 'online' : 'offline'}" title="Сервис ${SERVICE_NAMES[key]}${online ? ' доступен' : ' недоступен'}">
      <i class="dot"></i>${SERVICE_NAMES[key]}</span>`);
  }
  $('#health-pills').innerHTML = pills.join('');
  $('#clock').textContent = new Date().toLocaleTimeString('ru-RU', { hour12: false });
}

function renderBadges() {
  const activeOrders = state.orders.filter((o) => o.status === 'new' || o.status === 'ready').length;
  const awaiting = state.tasks.filter((t) => t.status === 'awaiting').length;
  const bo = $('#badge-orders');
  bo.textContent = activeOrders;
  bo.classList.toggle('show', activeOrders > 0);
  const bw = $('#badge-warehouse');
  bw.textContent = awaiting;
  bw.classList.toggle('show', awaiting > 0);
}

function renderCart(total, stockBy, warehouseOnline) {
  const box = $('#cart-items');
  const entries = Object.entries(state.cart)
    .map(([pid, qty]) => ({ product: state.products.find((p) => p.id === Number(pid)), qty }))
    .filter((e) => e.product && e.qty > 0);

  if (!entries.length) {
    box.innerHTML = '<div class="cart-empty">Корзина пуста.<br>Добавьте товары с витрины 👈</div>';
  } else {
    box.innerHTML = entries.map(({ product: p, qty }) => {
      const st = stockBy.get(p.id);
      const available = st ? st.available : 0;
      const warn = warehouseOnline && st && qty > available
        ? `<div class="ci-warn">На складе ${available} шт. — заказ будет отклонён складом</div>` : '';
      return `<div class="cart-item">
        <div class="ci-icon">${esc(p.icon)}</div>
        <div class="ci-info">
          <div class="ci-name">${esc(p.name)}</div>
          <div class="ci-price">${fmtMoney(p.price)} × ${qty} = <b>${fmtMoney(p.price * qty)}</b></div>
          ${warn}
        </div>
        <div class="qty-ctl">
          <button data-action="qty-dec" data-id="${p.id}" title="Уменьшить">−</button>
          <span>${qty}</span>
          <button data-action="qty-inc" data-id="${p.id}" title="Увеличить">+</button>
        </div>
        <button class="ci-remove" data-action="cart-remove" data-id="${p.id}" title="Удалить из корзины">✕</button>
      </div>`;
    }).join('');
  }

  $('#cart-total').textContent = fmtMoney(total);
  const btn = $('#checkout-btn');
  btn.disabled = state.busy || entries.length === 0;
  btn.textContent = state.busy ? 'Отправляем заказ…' : 'Оформить заказ';
}

function renderShop() {
  const stockBy = new Map(state.stock.map((s) => [s.product_id, s]));
  const warehouseOnline = isOnline('warehouse');

  const grid = $('#product-grid');
  if (!state.products.length) {
    grid.innerHTML = '<div class="empty-card" style="grid-column:1/-1"><span class="big-ico">📦</span>Каталог пуст или сервис каталога недоступен</div>';
  } else {
    grid.innerHTML = state.products.map((p) => {
      const st = stockBy.get(p.id);
      let stockCls = 'na';
      let stockText = 'нет данных о складе';
      if (warehouseOnline && st) {
        if (st.available === 0) { stockCls = 'out'; stockText = 'Нет в наличии'; }
        else if (st.available <= 3) { stockCls = 'low'; stockText = `Мало: ${st.available} шт.`; }
        else { stockCls = 'ok'; stockText = `В наличии: ${st.available} шт.`; }
      }
      const inCart = state.cart[p.id] || 0;
      const out = warehouseOnline && st && st.available === 0;
      return `<article class="product-card ${out ? 'out' : ''}">
        <div class="product-top">
          <div class="product-icon">${esc(p.icon)}</div>
          <span class="stock-badge ${stockCls}">${stockText}</span>
        </div>
        <div>
          <div class="product-cat">${esc(p.category)}</div>
          <div class="product-name">${esc(p.name)}</div>
        </div>
        <div class="product-desc" title="${esc(p.description)}">${esc(p.description || 'Без описания')}</div>
        <div class="product-bottom">
          <div class="product-price">${fmtMoney(p.price)}</div>
          <button class="btn-mini" data-action="restock" data-id="${p.id}" title="Пополнить остаток на 5 шт. (событие product.restocked)">+5 шт.</button>
        </div>
        <div class="product-actions">
          <button class="btn btn-primary" data-action="add-to-cart" data-id="${p.id}" ${out ? 'disabled' : ''}>
            ${out ? 'Нет в наличии' : (inCart ? `В корзине: ${inCart} · ещё +` : 'В корзину')}
          </button>
        </div>
      </article>`;
    }).join('');
  }

  let total = 0;
  for (const [pid, qty] of Object.entries(state.cart)) {
    const p = state.products.find((x) => x.id === Number(pid));
    if (p) total += p.price * qty;
  }
  renderCart(total, stockBy, warehouseOnline);
}

function renderOrders() {
  const box = $('#orders-list');
  if (!state.orders.length) {
    box.innerHTML = '<div class="empty-card"><span class="big-ico">📦</span>Заказов пока нет. Оформите первый заказ на вкладке «Витрина».</div>';
    return;
  }
  box.innerHTML = state.orders.map((o) => {
    const st = ORDER_STATUS[o.status] || { label: o.status, cls: 'badge-new' };
    const items = o.items.map((i) => `<span class="chip">${esc(i.icon || '📦')} ${esc(i.name)} × ${i.qty} <span class="muted">· ${fmtMoney(i.subtotal)}</span></span>`).join('');
    const history = o.history.map((h, idx) => {
      const arrow = idx < o.history.length - 1 ? '<span class="hist-arrow">→</span>' : '';
      return `<span class="hist-step hist-${esc(h.status)}" title="${esc(h.comment || '')}">${fmtTime(h.ts)} ${HISTORY_LABEL[h.status] || esc(h.status)}</span>${arrow}`;
    }).join('');
    return `<article class="order-card">
      <div class="order-head">
        <div class="order-id">Заказ <span>№${o.id}</span></div>
        <span class="badge ${st.cls}">${st.label}</span>
      </div>
      <div class="order-meta">👤 ${esc(o.customer)} &nbsp;·&nbsp; 🕒 ${fmtDateTime(o.created_at)}</div>
      <div class="order-items">${items}</div>
      <div class="order-foot">
        <div class="order-history">${history}</div>
        <div class="order-total">${fmtMoney(o.total)}</div>
      </div>
    </article>`;
  }).join('');
}

function renderWarehouse() {
  const tasksBox = $('#warehouse-tasks');
  if (!isOnline('warehouse')) {
    tasksBox.innerHTML = '<div class="empty-card"><span class="big-ico">🏭</span>Сервис склада недоступен</div>';
  } else if (!state.tasks.length) {
    tasksBox.innerHTML = '<div class="empty-card"><span class="big-ico">📋</span>Задач на сборку пока нет. Оформите заказ — склад получит событие <code>order.created</code>.</div>';
  } else {
    tasksBox.innerHTML = state.tasks.map((t) => {
      const items = t.items.map((i) => `<span class="chip">${esc(i.icon || '📦')} ${esc(i.name)} × ${i.qty}</span>`).join('');
      const side = t.status === 'awaiting'
        ? `<span class="badge badge-warn">Ожидает сборки</span>
           <button class="btn btn-primary" data-action="ship" data-order="${t.order_id}">📦 Собрать и отправить</button>`
        : `<span class="badge badge-shipped">Передан в доставку</span><span class="muted small">${fmtTime(t.shipped_at)}</span>`;
      return `<article class="task-card ${esc(t.status)}">
        <div class="task-main">
          <div class="task-title">Заказ №${t.order_id} <span class="muted" style="font-weight:500">· ${esc(t.customer)}</span></div>
          <div class="task-items">${items}</div>
          <div class="task-meta">Сумма: ${fmtMoney(t.total)} · поступил ${fmtDateTime(t.created_at)}</div>
        </div>
        <div class="task-side">${side}</div>
      </article>`;
    }).join('');
  }

  const iconBy = new Map(state.products.map((p) => [p.id, p.icon]));
  const stockBox = $('#warehouse-stock');
  if (!state.stock.length) {
    stockBox.innerHTML = '<div class="empty-card" style="grid-column:1/-1"><span class="big-ico">📦</span>Нет данных об остатках</div>';
  } else {
    stockBox.innerHTML = state.stock.map((s) => {
      const cls = s.available === 0 ? 'out' : s.available <= 3 ? 'low' : '';
      return `<div class="stock-card ${cls}">
        <div class="stock-top"><span class="stock-ico">${esc(iconBy.get(s.product_id) || '📦')}</span><span class="stock-name">${esc(s.name)}</span></div>
        <div class="stock-nums">
          <div><b>${s.available}</b><small>свободно</small></div>
          <div><b>${s.reserved}</b><small>резерв</small></div>
          <div><b>${s.total_received}</b><small>поступало</small></div>
        </div>
      </div>`;
    }).join('');
  }
}

function renderNotifications() {
  const box = $('#notifications-list');
  if (!state.notifications.length) {
    box.innerHTML = '<div class="empty-card"><span class="big-ico">🔔</span>Уведомлений пока нет. Они появятся после оформления первого заказа.</div>';
    return;
  }
  box.innerHTML = state.notifications.map((n) => `<article class="notif-card">
    <div class="notif-ico">🔔</div>
    <div class="notif-body">
      <div class="notif-msg">${esc(n.message)}</div>
      <div class="notif-meta">
        <span class="chip">Заказ №${n.order_id}</span>
        <span>👤 ${esc(n.customer)}</span><span>·</span>
        <span>🕒 ${fmtDateTime(n.created_at)}</span><span>·</span>
        <span>событие <code>${esc(n.event)}</code></span>
      </div>
    </div>
  </article>`).join('');
}

function renderMonitor() {
  const stats = state.stats;
  const totals = stats ? stats.totals : { published: 0, delivered: 0, acked: 0, retried: 0, dead: 0, requeued: 0, redelivered: 0 };
  const dlq = stats ? stats.dead_letter : [];
  const health = state.health;
  const online = health ? health.online : 0;
  const total = health ? health.total : SERVICE_ORDER.length;

  const dots = SERVICE_ORDER.map((key) => {
    const on = isOnline(key);
    return `<i class="${on ? 'on' : 'off'}" title="${SERVICE_NAMES[key]}"></i>`;
  }).join('');

  $('#monitor-cards').innerHTML = `
    <div class="stat-card sc-blue"><div class="sc-label">Опубликовано</div><div class="sc-value">${totals.published}</div><div class="sc-hint">событий от сервисов</div></div>
    <div class="stat-card sc-violet"><div class="sc-label">Доставлено</div><div class="sc-value">${totals.delivered}</div><div class="sc-hint">попыток доставки</div></div>
    <div class="stat-card sc-green"><div class="sc-label">Подтверждено</div><div class="sc-value">${totals.acked}</div><div class="sc-hint">успешно обработано (ack)</div></div>
    <div class="stat-card sc-amber"><div class="sc-label">Повторов</div><div class="sc-value">${totals.retried}</div><div class="sc-hint">nack → повтор с задержкой</div></div>
    <div class="stat-card sc-red"><div class="sc-label">В мёртвой очереди</div><div class="sc-value">${dlq.length}</div><div class="sc-hint">dead-letter</div></div>
    <div class="stat-card sc-cyan"><div class="sc-label">Сервисы онлайн</div><div class="sc-value">${online}/${total}<span class="status-dots">${dots}</span></div><div class="sc-hint">брокер, каталог, заказы, склад, уведомления</div></div>
  `;

  // Очереди
  const queues = stats ? stats.queues.slice() : [];
  if (!queues.some((q) => q.name === 'dead-letter')) {
    queues.push({ name: 'dead-letter', bindings: [], consumers: [], ready: 0, unacked: 0, acked: 0, dead: dlq.length, virtual: true });
  }
  const orderIdx = (name) => (name === 'dead-letter' ? 99 : ['warehouse.inbox', 'orders.inbox', 'notifications.inbox'].indexOf(name) === -1 ? 50 : ['warehouse.inbox', 'orders.inbox', 'notifications.inbox'].indexOf(name));
  queues.sort((a, b) => orderIdx(a.name) - orderIdx(b.name));

  $('#queues-grid').innerHTML = queues.map((q) => {
    const isDlq = q.name === 'dead-letter';
    const consumers = q.consumers.length
      ? q.consumers.map((c) => `<span class="consumer-chip ${c.online ? 'online' : ''}"><i class="dot"></i>${esc(c.name)}</span>`).join('')
      : `<span class="muted small">${isDlq ? 'сообщения сюда помещает брокер' : 'нет активных потребителей'}</span>`;
    const bindings = q.bindings.length
      ? q.bindings.map((b) => `<code class="binding">${esc(b)}</code>`).join('')
      : '<code class="binding">внутренняя очередь брокера</code>';
    return `<div class="queue-card">
      <div class="queue-head">
        <code class="qname big">${esc(q.name)}</code>
        ${isDlq ? '<span class="badge badge-danger">DLQ</span>' : ''}
      </div>
      <div class="queue-consumers">${consumers}</div>
      <div class="queue-bindings">${bindings}</div>
      <div class="queue-nums">
        <div class="qn ready"><b>${q.ready}</b><small>готовы</small></div>
        <div class="qn unacked"><b>${q.unacked}</b><small>в обработке</small></div>
        <div class="qn acked"><b>${q.acked}</b><small>подтверждено</small></div>
        <div class="qn dead"><b>${q.dead}</b><small>в DLQ</small></div>
      </div>
    </div>`;
  }).join('');

  // Лента событий
  const body = $('#events-body');
  if (!state.events.length) {
    body.innerHTML = '<tr><td colspan="6" class="muted" style="text-align:center;padding:26px">Событий пока нет. Оформите заказ на витрине — здесь появится весь путь сообщений.</td></tr>';
  } else {
    body.innerHTML = state.events.map((ev) => {
      let route = '<span class="muted">—</span>';
      if (ev.publisher && ev.consumer) {
        route = `<span class="who">${esc(ev.publisher)}</span><span class="arrow">→</span><span class="who">${esc(ev.consumer)}</span>`;
      } else if (ev.publisher) {
        route = `<span class="who">${esc(ev.publisher)}</span>`;
      } else if (ev.consumer) {
        route = `<span class="who">${esc(ev.consumer)}</span>`;
      }
      const rk = ev.routing_key
        ? `<code class="rk rk-${rkClass(ev.routing_key)}">${esc(ev.routing_key)}</code>`
        : '<span class="muted">—</span>';
      const queue = ev.queue ? `<code class="qname">${esc(ev.queue)}</code>` : '<span class="muted">—</span>';
      return `<tr>
        <td class="ev-time">${fmtTime(ev.ts)}</td>
        <td><span class="ev-badge ev-${esc(ev.event)}">${EVENT_LABEL[ev.event] || esc(ev.event)}</span></td>
        <td>${rk}</td>
        <td>${queue}</td>
        <td class="ev-route">${route}</td>
        <td class="ev-detail">${esc(ev.detail || '')}</td>
      </tr>`;
    }).join('');
  }
  $('#events-count').textContent = state.events.length ? `показаны последние ${state.events.length} событий` : '';

  // Мёртвая очередь
  const dlqBox = $('#dlq-list');
  const replayAll = $('#replay-all-btn');
  if (!dlq.length) {
    dlqBox.innerHTML = '<div class="dlq-empty">Мёртвая очередь пуста — все сообщения успешно обработаны ✅<br><span class="small">Нажмите «Смоделировать сбой», чтобы увидеть повторы и DLQ в действии.</span></div>';
    replayAll.style.display = 'none';
  } else {
    replayAll.style.display = '';
    dlqBox.innerHTML = dlq.map((m) => `<div class="dlq-item">
      <div class="dlq-top">
        <code class="rk rk-${rkClass(m.routing_key)}">${esc(m.routing_key)}</code>
        <span class="muted small">${fmtTime(m.created_at)}</span>
      </div>
      <div class="dlq-error">${esc(m.error || 'ошибка обработки')}</div>
      <div class="dlq-meta">попыток: ${m.attempt}/${m.max_attempts} · издатель: ${esc(m.publisher || '—')} · исходная очередь: ${esc(m.origin_queue || '—')}</div>
      <button class="btn btn-ghost btn-sm" data-action="replay" data-id="${esc(m.id)}">↻ Переотправить</button>
    </div>`).join('');
  }
}

/* -------------------------------- действия ------------------------------- */

function switchTab(tab) {
  state.tab = tab;
  document.querySelectorAll('.tab').forEach((b) => b.classList.toggle('active', b.dataset.tab === tab));
  document.querySelectorAll('.tab-panel').forEach((p) => p.classList.toggle('active', p.id === `panel-${tab}`));
}

async function checkout() {
  if (state.busy) return;
  const customer = $('#customer-name').value.trim();
  const items = Object.entries(state.cart)
    .map(([pid, qty]) => ({ product_id: Number(pid), qty: Number(qty) }))
    .filter((i) => i.qty > 0);
  if (!customer) { toast('Укажите имя клиента', 'error'); $('#customer-name').focus(); return; }
  if (!items.length) { toast('Корзина пуста — добавьте товары', 'error'); return; }

  state.busy = true;
  renderShop();
  try {
    const order = await api('/api/orders/orders', { method: 'POST', body: JSON.stringify({ customer, items }) });
    state.cart = {};
    toast(`Заказ №${order.id} оформлен! Событие order.created отправлено в брокер`, 'success');
    await refresh();
    switchTab('orders');
  } catch (err) {
    toast(`Не удалось оформить заказ: ${err.message}`, 'error');
  } finally {
    state.busy = false;
    renderShop();
  }
}

async function shipOrder(orderId) {
  try {
    await api(`/api/warehouse/tasks/${orderId}/ship`, { method: 'POST' });
    toast(`Заказ №${orderId} собран и передан в доставку — событие order.shipped опубликовано`, 'success');
    await refresh();
  } catch (err) {
    toast(`Не удалось отправить заказ: ${err.message}`, 'error');
  }
}

async function restock(productId) {
  const p = state.products.find((x) => x.id === productId);
  try {
    await api(`/api/catalog/products/${productId}/restock`, { method: 'POST', body: JSON.stringify({ qty: 5 }) });
    toast(`Пополнение +5 шт. для «${p ? p.name : productId}» отправлено на склад`, 'success');
    await refresh();
  } catch (err) {
    toast(`Не удалось пополнить остаток: ${err.message}`, 'error');
  }
}

async function replayDead(messageIds) {
  try {
    const res = await api('/api/broker/api/v1/dead-letter/replay', {
      method: 'POST',
      body: JSON.stringify({ message_ids: messageIds }),
    });
    toast(`Возвращено в исходную очередь сообщений: ${res.replayed}`, 'info');
    await refresh();
  } catch (err) {
    toast(`Не удалось вернуть сообщение: ${err.message}`, 'error');
  }
}

async function simulateFailure() {
  try {
    await api('/api/broker/api/v1/publish', {
      method: 'POST',
      body: JSON.stringify({
        routing_key: 'order.created',
        publisher: 'panel',
        payload: { simulate_crash: true, note: 'Учебный сбой: обработчик склада выбросит исключение' },
      }),
    });
    toast('Тестовое «сломанное» событие отправлено. Брокер повторит доставку 5 раз (≈15 с), затем сообщение попадёт в DLQ', 'info');
    await refresh();
  } catch (err) {
    toast(`Не удалось отправить событие: ${err.message}`, 'error');
  }
}

/* ------------------------------- обработчики ------------------------------ */

document.addEventListener('click', (e) => {
  const tabBtn = e.target.closest('.tab');
  if (tabBtn) { switchTab(tabBtn.dataset.tab); return; }

  const el = e.target.closest('[data-action]');
  if (!el || el.disabled) return;
  const action = el.dataset.action;
  const id = el.dataset.id ? Number(el.dataset.id) : null;

  switch (action) {
    case 'add-to-cart': {
      const p = state.products.find((x) => x.id === id);
      if (!p) return;
      state.cart[id] = (state.cart[id] || 0) + 1;
      renderShop();
      break;
    }
    case 'qty-inc':
      if (id != null && state.cart[id]) { state.cart[id] += 1; renderShop(); }
      break;
    case 'qty-dec':
      if (id != null && state.cart[id]) {
        state.cart[id] -= 1;
        if (state.cart[id] <= 0) delete state.cart[id];
        renderShop();
      }
      break;
    case 'cart-remove':
      if (id != null) { delete state.cart[id]; renderShop(); }
      break;
    case 'checkout': checkout(); break;
    case 'ship': shipOrder(Number(el.dataset.order)); break;
    case 'restock': restock(id); break;
    case 'replay': replayDead([el.dataset.id]); break;
    case 'replay-all': replayDead(null); break;
    case 'simulate-failure': simulateFailure(); break;
    default: break;
  }
});

$('#product-form').addEventListener('submit', async (e) => {
  e.preventDefault();
  const form = e.target;
  const fd = new FormData(form);
  const body = {
    name: String(fd.get('name') || '').trim(),
    description: String(fd.get('description') || '').trim(),
    price: Number(fd.get('price')),
    category: String(fd.get('category') || '').trim() || 'Прочее',
    icon: String(fd.get('icon') || '').trim() || '📦',
    initial_stock: parseInt(fd.get('initial_stock'), 10) || 0,
  };
  if (!body.name) { toast('Укажите название товара', 'error'); return; }
  if (!Number.isFinite(body.price) || body.price < 0) { toast('Цена должна быть неотрицательным числом', 'error'); return; }
  try {
    const p = await api('/api/catalog/products', { method: 'POST', body: JSON.stringify(body) });
    toast(`Товар «${p.name}» добавлен — событие product.created отправлено в брокер`, 'success');
    form.reset();
    await refresh();
  } catch (err) {
    toast(`Не удалось добавить товар: ${err.message}`, 'error');
  }
});

/* --------------------------------- старт ---------------------------------- */

render();
pollLoop();
