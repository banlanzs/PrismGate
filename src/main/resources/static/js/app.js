/* ═══════════════════════════════════════════════════════════════
 * app.js — PrismGate Admin Console shared runtime
 * Theme · charts (pure SVG) · interactions · drawer/modal
 * Shell (sidebar + topbar) is now server-rendered by Thymeleaf.
 * ═══════════════════════════════════════════════════════════════ */
(function () {
  'use strict';

  /* ─── Token resolver (read computed CSS vars; theme-safe) ─── */
  function tok(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  /* ─── Theme ─────────────────────────────────────────────────── */
  function currentTheme() {
    return document.documentElement.getAttribute('data-theme') || 'dark';
  }
  function updateThemeIcon() {
    const el = document.getElementById('theme-icon');
    if (el) el.dataset.theme = currentTheme();
  }
  function toggleTheme() {
    const next = currentTheme() === 'dark' ? 'light' : 'dark';
    document.documentElement.setAttribute('data-theme', next);
    localStorage.setItem('gw-theme', next);
    updateThemeIcon();
    document.dispatchEvent(new CustomEvent('themechange', { detail: next }));
  }

  /* ─── Mobile sidebar ────────────────────────────────────────── */
  let mobileSidebarBackdrop = null;
  function setMobileSidebarOpen(open) {
    const sidebar = document.querySelector('.sidebar');
    const trigger = document.querySelector('.mobile-menu-btn');
    if (!sidebar) return;
    sidebar.classList.toggle('mobile-open', open);
    document.body.classList.toggle('sidebar-mobile-open', open);
    if (trigger) trigger.setAttribute('aria-expanded', String(open));
    if (mobileSidebarBackdrop) mobileSidebarBackdrop.hidden = !open;
  }
  function toggleSidebar() {
    const sidebar = document.querySelector('.sidebar');
    if (sidebar) setMobileSidebarOpen(!sidebar.classList.contains('mobile-open'));
  }
  function initMobileSidebar() {
    const sidebar = document.querySelector('.sidebar');
    if (!sidebar || mobileSidebarBackdrop) return;
    mobileSidebarBackdrop = document.createElement('button');
    mobileSidebarBackdrop.type = 'button';
    mobileSidebarBackdrop.className = 'sidebar-backdrop';
    mobileSidebarBackdrop.setAttribute('aria-label', '关闭导航');
    mobileSidebarBackdrop.hidden = true;
    mobileSidebarBackdrop.addEventListener('click', () => setMobileSidebarOpen(false));
    document.body.appendChild(mobileSidebarBackdrop);
    sidebar.querySelectorAll('a').forEach(link => link.addEventListener('click', () => setMobileSidebarOpen(false)));
    const media = window.matchMedia('(max-width: 820px)');
    const sync = () => {
      if (!media.matches) setMobileSidebarOpen(false);
    };
    media.addEventListener?.('change', sync);
  }

  /* ─── Sidebar collapse ─────────────────────────────────────── */
  function applySidebarCollapsed(state, persist = true) {
    var sidebar = document.querySelector('.sidebar');
    var shell = document.querySelector('.app-shell');
    var icon = document.getElementById('sidebarToggleIcon');
    var button = document.getElementById('sidebarToggleBtn');
    if (sidebar) sidebar.classList.toggle('collapsed', state);
    if (shell) shell.classList.toggle('sidebar-collapsed', state);
    if (icon) {
      icon.querySelector('[data-sidebar-icon="collapse"]')?.toggleAttribute('hidden', state);
      icon.querySelector('[data-sidebar-icon="expand"]')?.toggleAttribute('hidden', !state);
    }
    if (button) {
      button.setAttribute('aria-expanded', String(!state));
      button.setAttribute('aria-label', state ? '展开侧边栏' : '折叠侧边栏');
      button.title = state ? '展开侧边栏' : '折叠侧边栏';
    }
    if (persist) localStorage.setItem('gw-sidebar-collapsed', state ? '1' : '0');
  }
  function initSidebarCollapse() {
    var saved = localStorage.getItem('gw-sidebar-collapsed') === '1';
    var media = window.matchMedia('(max-width: 820px)');
    applySidebarCollapsed(media.matches ? false : saved, false);
    media.addEventListener?.('change', function(e) {
      applySidebarCollapsed(e.matches ? false : localStorage.getItem('gw-sidebar-collapsed') === '1', false);
    });
    var btn = document.getElementById('sidebarToggleBtn');
    if (btn) {
      btn.addEventListener('click', function() {
        var cur = document.querySelector('.sidebar')?.classList.contains('collapsed');
        applySidebarCollapsed(!cur);
      });
    }
  }

  /* ─── Account menu ──────────────────────────────────────────── */
  function closeAccountMenus() {
    document.querySelectorAll('.account-menu').forEach(menu => {
      const trigger = menu.querySelector('.account-trigger');
      const popover = menu.querySelector('.account-popover');
      if (trigger) trigger.setAttribute('aria-expanded', 'false');
      if (popover) popover.hidden = true;
    });
  }
  function toggleAccountMenu(trigger) {
    const menu = trigger.closest('.account-menu');
    const popover = menu?.querySelector('.account-popover');
    if (!popover) return;
    const isOpen = trigger.getAttribute('aria-expanded') === 'true';
    closeAccountMenus();
    trigger.setAttribute('aria-expanded', String(!isOpen));
    popover.hidden = isOpen;
  }

  /* ─── Toast ─────────────────────────────────────────────────── */
  function toast(msg) {
    let c = document.querySelector('.toast-container');
    if (!c) {
      c = document.createElement('div');
      c.className = 'toast-container';
      c.setAttribute('role', 'status');
      c.setAttribute('aria-live', 'polite');
      c.setAttribute('aria-atomic', 'true');
      document.body.appendChild(c);
    }
    const t = document.createElement('div');
    t.className = 'toast';
    t.textContent = msg;
    c.appendChild(t);
    setTimeout(() => { t.style.opacity = '0'; setTimeout(() => t.remove(), 300); }, 2200);
  }

  /* ─── Copy ──────────────────────────────────────────────────── */
  function copyText(text, btn) {
    navigator.clipboard?.writeText(text).then(() => {
      if (btn) { btn.classList.add('copied'); setTimeout(() => btn.classList.remove('copied'), 1400); }
      toast('已复制到剪贴板');
    }).catch(() => toast('复制失败'));
  }

  /* ─── Drawer / Modal ────────────────────────────────────────── */
  // modal:  .modal-overlay > .modal（嵌套）
  // drawer: .drawer-overlay + .drawer（兄弟）
  // open 只加在 overlay 上；drawer 靠 CSS `.drawer-overlay.open ~ .drawer` 联动
  const focusableSelector = [
    'a[href]', 'button:not([disabled])', 'input:not([disabled])',
    'select:not([disabled])', 'textarea:not([disabled])',
    '[tabindex]:not([tabindex="-1"])'
  ].join(',');
  let lastOverlayTrigger = null;

  function overlayParts(el) {
    if (el.classList.contains('modal')) {
      const container = el.closest('.modal-overlay') || el;
      return { container, dialog: el };
    }
    if (el.classList.contains('drawer')) {
      return { container: el.previousElementSibling, dialog: el };
    }
    if (el.classList.contains('drawer-overlay')) {
      return { container: el, dialog: el.nextElementSibling };
    }
    return { container: el, dialog: el.querySelector('.modal') || el };
  }

  function setOverlayAccessibility(parts, open) {
    if (!parts.container || !parts.dialog) return;
    parts.container.inert = !open;
    parts.container.setAttribute('aria-hidden', String(!open));
    if (parts.dialog !== parts.container) {
      parts.dialog.inert = !open;
      parts.dialog.setAttribute('aria-hidden', String(!open));
    }
    parts.dialog.setAttribute('role', 'dialog');
    parts.dialog.setAttribute('aria-modal', 'true');
    if (!parts.dialog.hasAttribute('tabindex')) parts.dialog.tabIndex = -1;
  }

  function focusOverlay(parts) {
    const preferred = parts.dialog.querySelector('[autofocus]');
    const first = preferred || Array.from(parts.dialog.querySelectorAll(focusableSelector))
      .find(node => !node.hidden && node.getClientRects().length > 0);
    (first || parts.dialog).focus();
  }

  function activeOverlayParts() {
    const open = Array.from(document.querySelectorAll('.modal-overlay.open, .drawer-overlay.open')).pop();
    return open ? overlayParts(open) : null;
  }

  function trapOverlayFocus(event) {
    if (event.key !== 'Tab') return;
    const parts = activeOverlayParts();
    if (!parts) return;
    const items = Array.from(parts.dialog.querySelectorAll(focusableSelector))
      .filter(node => !node.hidden && node.getClientRects().length > 0);
    if (!items.length) {
      event.preventDefault();
      parts.dialog.focus();
      return;
    }
    const first = items[0];
    const last = items[items.length - 1];
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault();
      last.focus();
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault();
      first.focus();
    }
  }

  function initOverlays() {
    document.querySelectorAll('.modal-overlay, .drawer-overlay').forEach(el => {
      setOverlayAccessibility(overlayParts(el), false);
    });
  }

  function openOverlay(selector) {
    const el = document.querySelector(selector);
    if (!el) return;
    const parts = overlayParts(el);
    lastOverlayTrigger = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    parts.container?.classList.add('open');
    if (parts.dialog?.classList.contains('drawer')) parts.dialog.classList.add('open');
    setOverlayAccessibility(parts, true);
    document.body.style.overflow = 'hidden';
    requestAnimationFrame(() => focusOverlay(parts));
  }
  function closeOverlay(el) {
    if (!el) return;
    const parts = overlayParts(el);
    parts.container?.classList.remove('open');
    if (parts.dialog?.classList.contains('drawer')) parts.dialog.classList.remove('open');
    setOverlayAccessibility(parts, false);
    document.body.style.overflow = document.querySelector('.modal-overlay.open, .drawer-overlay.open') ? 'hidden' : '';
    if (lastOverlayTrigger?.isConnected) lastOverlayTrigger.focus();
    lastOverlayTrigger = null;
  }

  /* ─── Tabs ──────────────────────────────────────────────────── */
  function initTabs(root) {
    root.querySelectorAll('[data-tab-group]').forEach(group => {
      const groupName = group.dataset.tabGroup;
      const tabs = Array.from(group.querySelectorAll('.tab'));
      group.setAttribute('role', 'tablist');
      group.setAttribute('aria-label', group.getAttribute('aria-label') || '视图切换');
      function activate(tab, moveFocus) {
        tabs.forEach(item => {
          const active = item === tab;
          item.classList.toggle('active', active);
          item.setAttribute('aria-selected', String(active));
          item.tabIndex = active ? 0 : -1;
        });
        const panels = document.querySelectorAll('[data-tab-panel="' + groupName + '"]');
        panels.forEach(panel => panel.hidden = panel.dataset.tabId !== tab.dataset.tab);
        if (moveFocus) tab.focus();
      }
      tabs.forEach((tab, index) => {
        tab.setAttribute('role', 'tab');
        tab.setAttribute('aria-selected', String(tab.classList.contains('active')));
        tab.tabIndex = tab.classList.contains('active') ? 0 : -1;
        tab.addEventListener('click', () => activate(tab, false));
        tab.addEventListener('keydown', event => {
          let next = null;
          if (event.key === 'ArrowRight') next = tabs[(index + 1) % tabs.length];
          if (event.key === 'ArrowLeft') next = tabs[(index - 1 + tabs.length) % tabs.length];
          if (event.key === 'Home') next = tabs[0];
          if (event.key === 'End') next = tabs[tabs.length - 1];
          if (!next) return;
          event.preventDefault();
          activate(next, true);
          next.click();
        });
      });
    });
  }

  /* ─── Table search ──────────────────────────────────────────── */
  function initTableSearch(input, tbody) {
    input.addEventListener('input', () => {
      const q = input.value.toLowerCase().trim();
      tbody.querySelectorAll('tr').forEach(tr => {
        tr.style.display = tr.textContent.toLowerCase().includes(q) ? '' : 'none';
      });
    });
  }

  /* ─── Number formatting ─────────────────────────────────────── */
  function fmt(n) {
    if (n >= 1e18) return (n / 1e18).toFixed(2) + 'E';
    if (n >= 1e6) return (n / 1e6).toFixed(2) + 'M';
    if (n >= 1e3) return (n / 1e3).toFixed(1) + 'K';
    return String(n);
  }
  /** 与 fmt 相同的 K/M/E 单位格式化（明确命名，供模板内联使用） */
  function fmtTokens(n) { return fmt(n); }
  function fmtMoney(n) {
    return '$' + (n >= 1e3 ? (n / 1e3).toFixed(2) + 'K' : n.toFixed(2));
  }

  /* ═══ Chart renderers (pure SVG, viewBox 800×H, non-scaling strokes) ═══ */

  function renderLineChart(el, opts) {
    const { series, height = 240, yMax, xLabels, area = true, gridLines = 4, fmtY = fmt } = opts;
    const W = 800, H = height;
    const padL = 44, padR = 16, padT = 16, padB = 28;
    const plotW = W - padL - padR, plotH = H - padT - padB;
    // points may be numbers or {y} objects
    const val = p => (typeof p === 'number' ? p : p.y);
    const allVals = series.flatMap(s => s.points.map(val));
    const max = yMax ?? Math.max(...allVals) * 1.15;
    const n = series[0].points.length;
    const xAt = i => padL + (n > 1 ? (i / (n - 1)) * plotW : 0);
    const yAt = v => padT + plotH - (max ? (v / max) * plotH : 0);
    const border = tok('--border'), muted = tok('--muted');

    let grid = '';
    for (let i = 0; i <= gridLines; i++) {
      const v = (max / gridLines) * i;
      const y = yAt(v);
      grid += `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="${border}" stroke-width="1" vector-effect="non-scaling-stroke"/>`;
      grid += `<text x="${padL - 8}" y="${y + 3}" text-anchor="end" font-size="11" fill="${muted}">${fmtY(v)}</text>`;
    }
    let xlbls = '';
    const step = Math.max(1, Math.ceil(n / 8));
    xLabels.forEach((lb, i) => {
      if (i % step !== 0 && i !== n - 1) return;
      xlbls += `<text x="${xAt(i)}" y="${H - 8}" text-anchor="middle" font-size="11" fill="${muted}">${lb}</text>`;
    });
    let paths = '';
    series.forEach(s => {
      if (area) {
        const ad = `M ${xAt(0)} ${yAt(0)} ` + s.points.map((p, i) => `L ${xAt(i)} ${yAt(val(p))}`).join(' ') + ` L ${xAt(n - 1)} ${yAt(0)} Z`;
        paths += `<path d="${ad}" fill="${s.color}" opacity="0.10"/>`;
      }
      const d = s.points.map((p, i) => `${i === 0 ? 'M' : 'L'} ${xAt(i)} ${yAt(val(p))}`).join(' ');
      paths += `<path d="${d}" fill="none" stroke="${s.color}" stroke-width="2" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round"/>`;
    });
    // 交互层: 十字准线 + 各系列圆点 (初始隐藏)，配合下方 tooltip 悬停显示数值
    const surface = tok('--surface');
    let dots = '';
    series.forEach(s => {
      dots += `<circle class="lc-dot" r="3.5" fill="${s.color}" stroke="${surface}" stroke-width="1.5" style="display:none"/>`;
    });
    const cross = `<line class="lc-cross" x1="0" y1="${padT}" x2="0" y2="${padT + plotH}" stroke="${muted}" stroke-width="1" stroke-dasharray="3 3" vector-effect="non-scaling-stroke" style="display:none"/>`;
    el.style.position = 'relative';
    el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid meet" role="img" aria-label="折线图" style="cursor:crosshair">${grid}${xlbls}${paths}${cross}${dots}</svg>`;
    wireLineChartTooltip(el, { series, xLabels, val, xAt, yAt, n, plotW, padL, padT, fmtY });
  }

  /** 给折线图挂载悬停 tooltip: 就近取 x 索引 -> 十字准线 + 圆点 + 数值卡片 (参考 ccLoad stats tooltip 信息形态). */
  function wireLineChartTooltip(el, ctx) {
    const { series, xLabels, val, xAt, yAt, n, plotW, padL, padT, fmtY } = ctx;
    const svg = el.querySelector('svg');
    const crossEl = svg.querySelector('.lc-cross');
    const dotEls = svg.querySelectorAll('.lc-dot');
    if (!svg || n < 1) return;

    const tip = document.createElement('div');
    tip.className = 'lc-tip';
    tip.style.cssText = 'position:absolute;pointer-events:none;display:none;z-index:5;padding:8px 10px;'
      + 'border-radius:6px;font-size:12px;line-height:1.6;background:var(--surface);border:1px solid var(--border);'
      + 'box-shadow:0 4px 14px rgba(0,0,0,.14);white-space:nowrap';
    el.appendChild(tip);

    function hide() {
      tip.style.display = 'none';
      crossEl.style.display = 'none';
      dotEls.forEach(d => (d.style.display = 'none'));
    }

    function move(ev) {
      const ctm = svg.getScreenCTM();
      if (!ctm) return;
      const pt = svg.createSVGPoint();
      pt.x = ev.clientX; pt.y = ev.clientY;
      const ux = pt.matrixTransform(ctm.inverse()).x;
      let i = n > 1 ? Math.round((ux - padL) / (plotW || 1) * (n - 1)) : 0;
      i = Math.max(0, Math.min(n - 1, i));
      const cx = xAt(i);
      crossEl.setAttribute('x1', cx);
      crossEl.setAttribute('x2', cx);
      crossEl.style.display = '';
      let rows = '';
      dotEls.forEach((d, si) => {
        const v = val(series[si].points[i]);
        d.setAttribute('cx', cx);
        d.setAttribute('cy', yAt(v));
        d.style.display = '';
        const nm = series[si].name;
        rows += `<div style="display:flex;align-items:center;gap:6px">`
          + `<span style="width:8px;height:8px;border-radius:50%;background:${series[si].color};display:inline-block"></span>`
          + (nm ? `<span style="color:var(--muted)">${nm}</span>` : '')
          + `<strong style="margin-left:auto;padding-left:8px">${fmtY(v)}</strong></div>`;
      });
      tip.innerHTML = `<div style="font-weight:600;margin-bottom:4px">${xLabels[i] ?? ''}</div>${rows}`;
      tip.style.display = 'block';
      // 用 CTM 正向把绘图坐标 (cx,padT) 映射回像素，定位 tooltip
      const top = svg.createSVGPoint();
      top.x = cx; top.y = padT;
      const scr = top.matrixTransform(ctm);
      const rect = el.getBoundingClientRect();
      let left = scr.x - rect.left + 12;
      let ty = ev.clientY - rect.top + 12;
      const tw = tip.offsetWidth, th = tip.offsetHeight;
      if (left + tw > el.clientWidth) left = scr.x - rect.left - tw - 12;
      if (left < 0) left = 4;
      if (ty + th > el.clientHeight) ty = el.clientHeight - th - 4;
      if (ty < 0) ty = 4;
      tip.style.left = left + 'px';
      tip.style.top = ty + 'px';
    }

    svg.addEventListener('mousemove', move);
    svg.addEventListener('mouseleave', hide);
  }

  function renderBarChart(el, opts) {
    const { bars, height = 220, fmtY = fmt } = opts;
    const W = 800, H = height;
    const padL = 44, padR = 16, padT = 16, padB = 40;
    const plotW = W - padL - padR, plotH = H - padT - padB;
    const max = Math.max(...bars.map(b => b.value)) * 1.15;
    const n = bars.length;
    const bw = Math.min(36, (plotW / n) * 0.6);
    const gap = (plotW / n);
    const border = tok('--border'), muted = tok('--muted');
    let grid = '';
    for (let i = 0; i <= 4; i++) {
      const v = (max / 4) * i, y = padT + plotH - (v / max) * plotH;
      grid += `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="${border}" stroke-width="1" vector-effect="non-scaling-stroke"/>`;
      grid += `<text x="${padL - 8}" y="${y + 3}" text-anchor="end" font-size="11" fill="${muted}">${fmtY(v)}</text>`;
    }
    let barsHTML = '';
    bars.forEach((b, i) => {
      const x = padL + i * gap + (gap - bw) / 2;
      const h = (b.value / max) * plotH;
      const y = padT + plotH - h;
      barsHTML += `<rect x="${x}" y="${y}" width="${bw}" height="${h}" rx="2" fill="${b.color || tok('--accent')}"/>`;
      barsHTML += `<text x="${x + bw / 2}" y="${H - 20}" text-anchor="middle" font-size="11" fill="${muted}">${b.label}</text>`;
    });
    el.innerHTML = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid meet" role="img" aria-label="柱状图">${grid}${barsHTML}</svg>`;
  }

  function renderDonut(el, opts) {
    const { segments, size = 180, thickness = 16, centerValue, centerLabel } = opts;
    const r = (size - thickness) / 2;
    const cx = size / 2, cy = size / 2;
    const circ = 2 * Math.PI * r;
    const total = segments.reduce((s, x) => s + x.value, 0) || 1;
    let offset = 0;
    let segs = '';
    segments.forEach(s => {
      const len = (s.value / total) * circ;
      segs += `<circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="${s.color}" stroke-width="${thickness}"
        stroke-dasharray="${len} ${circ - len}" stroke-dashoffset="${-offset}" transform="rotate(-90 ${cx} ${cy})" stroke-linecap="butt"/>`;
      offset += len;
    });
    const fg = tok('--fg'), muted = tok('--muted');
    el.innerHTML = `<svg viewBox="0 0 ${size} ${size}" width="${size}" height="${size}" role="img" aria-label="环形图">
      <circle cx="${cx}" cy="${cy}" r="${r}" fill="none" stroke="${tok('--border')}" stroke-width="${thickness}"/>
      ${segs}
      <text x="${cx}" y="${cy - 2}" text-anchor="middle" font-size="22" font-weight="700" fill="${fg}" font-family="${tok('--font-mono')}">${centerValue}</text>
      <text x="${cx}" y="${cy + 18}" text-anchor="middle" font-size="12" fill="${muted}">${centerLabel}</text>
    </svg>`;
  }

  function renderSparkline(el, points, opts = {}) {
    const { color, width = 90, height = 28 } = opts;
    const max = Math.max(...points), min = Math.min(...points);
    const range = max - min || 1;
    const n = points.length;
    const xAt = i => (i / (n - 1)) * (width - 2) + 1;
    const yAt = v => height - 2 - ((v - min) / range) * (height - 4);
    const d = points.map((v, i) => `${i === 0 ? 'M' : 'L'} ${xAt(i).toFixed(1)} ${yAt(v).toFixed(1)}`).join(' ');
    el.classList.add('sparkline');
    el.innerHTML = `<svg viewBox="0 0 ${width} ${height}" width="${width}" height="${height}">
      <path d="${d}" fill="none" stroke="${color || tok('--accent')}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>
    </svg>`;
  }

  /* ─── Global event wiring ────────────────────────────────────── */
  document.addEventListener('click', (e) => {
    const t = e.target.closest('[data-toggle]');
    if (!t) {
      if (!e.target.closest('.account-menu')) closeAccountMenus();
      return;
    }
    const kind = t.dataset.toggle;
    if (kind === 'theme') return toggleTheme();
    if (kind === 'sidebar') return toggleSidebar();
    if (kind === 'account-menu') return toggleAccountMenu(t);
    if (kind === 'drawer' || kind === 'modal') return openOverlay(t.dataset.target);
    if (kind === 'close') {
      // 优先找 overlay（modal 是嵌套结构，close 按钮在 .modal 内层）
      const ov = t.closest('.modal-overlay, .drawer-overlay')
              || t.closest('.drawer, .modal');
      if (ov) closeOverlay(ov);
    }
    if (kind === 'copy') return copyText(t.dataset.copy || t.previousElementSibling?.textContent || '', t);
    if (kind === 'action') return toast(t.dataset.action ? `已执行：${t.dataset.action}` : '操作完成');
  });
  document.addEventListener('keydown', (e) => {
    trapOverlayFocus(e);
    if (e.key === 'Escape') {
      closeAccountMenus();
      const active = activeOverlayParts();
      if (active) {
        closeOverlay(active.container);
        return;
      }
      setMobileSidebarOpen(false);
    }
  });
  // click on overlay backdrop closes
  document.addEventListener('mousedown', (e) => {
    if (e.target.classList.contains('drawer-overlay') || e.target.classList.contains('modal-overlay')) {
      closeOverlay(e.target);
    }
  });

  /* ─── Boot ──────────────────────────────────────────────────── */
  function boot() {
    updateThemeIcon();
    initMobileSidebar();
    initSidebarCollapse();
    initOverlays();
    initTabs(document);
    // wire table search inputs declared with data-search-table
    document.querySelectorAll('[data-search-table]').forEach(input => {
      const tbody = document.querySelector(input.dataset.searchTable + ' tbody');
      if (tbody) initTableSearch(input, tbody);
    });
    // 全局 token 格式化：仅格式化 .token-num（勿用 .token-val，其 display:inline-flex 会破坏表格列）
    // 优先 data-raw（配额/已用等），确保 K/M/E 单位可靠应用
    document.querySelectorAll('.token-num').forEach(el => {
      const rawAttr = el.getAttribute('data-raw');
      const raw = rawAttr != null && rawAttr !== ''
        ? Number(rawAttr)
        : Number(String(el.textContent || '').replace(/,/g, '').trim());
      if (!isNaN(raw)) el.textContent = fmtTokens(raw);
    });
    // signal page scripts that shell + DOM are ready
    document.dispatchEvent(new CustomEvent('app:ready'));
  }

  // Expose renderers + helpers globally for page scripts
  window.GW = {
    tok, fmt, fmtTokens, fmtMoney, toast, copyText, openOverlay, closeOverlay,
    renderLineChart, renderBarChart, renderDonut, renderSparkline,
  };

  /* ─── Visibility-aware polling ────────────────────────────────── */
  // Pages should use GW.poll(callback, intervalMs) instead of raw setInterval.
  // Polling automatically pauses when the tab is hidden/backgrounded.
  var _pollingJobs = [];
  var _pageVisible = !document.hidden;

  document.addEventListener('visibilitychange', function () {
    _pageVisible = !document.hidden;
  });

  GW.poll = function (fn, intervalMs) {
    var id = setInterval(function () {
      if (!_pageVisible) return;
      fn();
    }, intervalMs);
    _pollingJobs.push(id);
    return id;
  };

  GW.clearPoll = function (id) {
    if (id != null) {
      clearInterval(id);
      _pollingJobs = _pollingJobs.filter(function (j) { return j !== id; });
    }
  };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot);
  } else {
    boot();
  }
})();
