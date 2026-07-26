(function () {
  'use strict';

  const STORAGE_KEY = 'gw-playground-v1';
  const state = {
    messages: [],
    pending: false,
    error: null,
    abortController: null,
    persistTimer: null
  };
  const source = document.getElementById('playground-model-source');
  const channelField = document.getElementById('playground-channel-field');
  const channel = document.getElementById('playground-channel');
  const model = document.getElementById('playground-model');
  const temperature = document.getElementById('playground-temperature');
  const temperatureValue = document.getElementById('playground-temperature-value');
  const maxTokens = document.getElementById('playground-max-tokens');
  const systemPrompt = document.getElementById('playground-system-prompt');
  const messages = document.getElementById('playground-messages');
  const empty = document.getElementById('playground-empty');
  const selection = document.getElementById('playground-selection');
  const status = document.getElementById('playground-status');
  const form = document.getElementById('playground-form');
  const input = document.getElementById('playground-input');
  const submit = document.getElementById('playground-submit');
  const retry = document.getElementById('playground-retry');
  const clear = document.getElementById('playground-clear');
  const chatEndpoint = form.dataset.chatEndpoint;
  const imageEndpoint = form.dataset.imageEndpoint || '/api/playground/image';

  if (window.marked) {
    marked.setOptions({
      gfm: true,
      breaks: true
    });
  }

  if (window.mermaid) {
    mermaid.initialize({
      startOnLoad: false,
      theme: 'default',
      securityLevel: 'loose',
      logLevel: 'error',
      suppressErrors: true
    });
  }

  /* ---- settings collapse ---- */
  var settingsToggle = document.getElementById('playground-settings-toggle');
  var settingsSidebar = document.querySelector('.playground-settings');
  var settingsWorkbench = document.querySelector('.playground-workbench');
  var settingsCollapsed = false;

  function setSettingsCollapsed(collapsed) {
    settingsCollapsed = collapsed;
    settingsSidebar.classList.toggle('is-collapsed', collapsed);
    settingsWorkbench.classList.toggle('is-settings-collapsed', collapsed);
    settingsToggle.setAttribute('aria-label', collapsed ? '展开设置' : '折叠设置');
    settingsToggle.title = collapsed ? '展开设置' : '折叠设置';
    try { localStorage.setItem('gw-playground-settings-collapsed', collapsed ? '1' : '0'); } catch (_) { /* noop */ }
  }

  settingsToggle.addEventListener('click', function () {
    setSettingsCollapsed(!settingsCollapsed);
  });

  try {
    var saved = localStorage.getItem('gw-playground-settings-collapsed');
    if (saved === '1') setSettingsCollapsed(true);
  } catch (_) { /* noop */ }
  /* ---- /settings collapse ---- */

  function setOptions(select, items, placeholder) {
    select.replaceChildren();
    if (!items.length) {
      const option = new Option(placeholder, '');
      select.add(option);
      select.disabled = true;
      return;
    }
    select.disabled = false;
    items.forEach(item => select.add(new Option(item.label, item.value)));
  }

  function selectedChannel() {
    return playgroundChannels.find(item => String(item.id) === channel.value);
  }

  function isImageChannel(ch) {
    return ch && (ch.kind === 'image' || ch.protocol === 'IMAGE' || ch.providerType === 'IMAGE');
  }

  function isImageMode() {
    return source.value === 'channel' && isImageChannel(selectedChannel());
  }

  function channelLabel(item) {
    const name = item.name || ('渠道 #' + item.id);
    return isImageChannel(item) ? (name + ' · 生图') : name;
  }

  function syncModels(preferredModel) {
    const values = source.value === 'channel'
      ? (selectedChannel()?.models || [])
      : playgroundGatewayModels;
    setOptions(model, values.map(value => ({ value, label: value })), '暂无可用模型');
    if (preferredModel && values.includes(preferredModel)) {
      model.value = preferredModel;
    }
    syncSelection();
    syncImageUi();
  }

  function syncSource(preferredChannelId, preferredModel) {
    const fixed = source.value === 'channel';
    channelField.hidden = !fixed;
    if (fixed) {
      setOptions(channel, playgroundChannels.map(item => ({
        value: String(item.id),
        label: channelLabel(item)
      })), '暂无可用渠道');
      if (preferredChannelId != null
          && playgroundChannels.some(item => String(item.id) === String(preferredChannelId))) {
        channel.value = String(preferredChannelId);
      }
    }
    syncModels(preferredModel);
  }

  function syncSelection() {
    if (!model.value) {
      selection.textContent = '尚未选择模型';
      return;
    }
    if (source.value === 'channel') {
      const ch = selectedChannel();
      const kind = isImageChannel(ch) ? '生图' : '对话';
      selection.textContent = model.value + ' · ' + (ch?.name || '渠道') + ' · ' + kind;
    } else {
      selection.textContent = model.value + ' · 自动调度';
    }
  }

  function syncImageUi() {
    const image = isImageMode();
    if (temperature) temperature.disabled = image;
    if (maxTokens) maxTokens.disabled = image;
    if (systemPrompt) {
      systemPrompt.disabled = image;
      systemPrompt.placeholder = image ? '生图模式不使用系统提示词' : '';
    }
    if (input) {
      input.placeholder = image ? '输入生图提示词 (prompt)' : '输入消息';
    }
  }

  function setStatus(kind, label) {
    status.className = 'badge ' + kind;
    status.innerHTML = '<span class="dot"></span>' + label;
  }

  function setSubmitMode(mode) {
    submit.dataset.mode = mode;
    submit.title = mode === 'stop' ? '中断' : '发送';
    submit.setAttribute('aria-label', mode === 'stop' ? '中断' : '发送');
    submit.classList.toggle('is-stop', mode === 'stop');
  }

  function persistSnapshot() {
    try {
      const snapshot = {
        version: 1,
        updatedAt: Date.now(),
        settings: {
          source: source.value,
          channelId: channel.value || null,
          model: model.value || null,
          temperature: Number(temperature.value),
          maxTokens: Number(maxTokens.value),
          systemPrompt: systemPrompt.value || ''
        },
        messages: state.messages
          .filter(item => item && item.role && !item.pending
            && (typeof item.content === 'string' || (item.images && item.images.length)))
          .map(item => ({
            role: item.role,
            content: item.content || '',
            reasoning: item.reasoning || '',
            images: Array.isArray(item.images) ? item.images.slice(0, 4).map(img => ({
              url: img.url || '',
              // b64 过大不落 localStorage
              b64_json: '',
              revised_prompt: img.revised_prompt || ''
            })).filter(img => img.url || img.revised_prompt) : undefined
          })),
        error: state.error || null
      };
      localStorage.setItem(STORAGE_KEY, JSON.stringify(snapshot));
    } catch (_) {
      // 隐私模式 / 配额满时忽略
    }
  }

  function schedulePersist() {
    if (state.persistTimer) clearTimeout(state.persistTimer);
    state.persistTimer = setTimeout(persistSnapshot, 120);
  }

  function loadSnapshot() {
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (!raw) return null;
      const data = JSON.parse(raw);
      if (!data || data.version !== 1 || !data.settings) return null;
      return data;
    } catch (_) {
      return null;
    }
  }

  function applySnapshot(snapshot) {
    if (!snapshot) return;
    const settings = snapshot.settings || {};
    if (settings.source === 'channel' || settings.source === 'gateway') {
      source.value = settings.source;
    }
    if (typeof settings.temperature === 'number' && !Number.isNaN(settings.temperature)) {
      temperature.value = String(settings.temperature);
      temperatureValue.textContent = Number(settings.temperature).toFixed(1);
    }
    if (typeof settings.maxTokens === 'number' && settings.maxTokens > 0) {
      maxTokens.value = String(settings.maxTokens);
    }
    if (typeof settings.systemPrompt === 'string') {
      systemPrompt.value = settings.systemPrompt;
    }
    syncSource(settings.channelId, settings.model);
    state.messages = Array.isArray(snapshot.messages)
      ? snapshot.messages
        .filter(item => item
          && (item.role === 'user' || item.role === 'assistant')
          && (typeof item.content === 'string' || (item.images && item.images.length)))
        .map(item => ({
          role: item.role,
          content: typeof item.content === 'string' ? item.content : '',
          reasoning: typeof item.reasoning === 'string' ? item.reasoning : '',
          images: Array.isArray(item.images) ? item.images : undefined,
          pending: false
        }))
      : [];
    state.error = typeof snapshot.error === 'string' ? snapshot.error : null;
    if (state.messages.length) setStatus('disabled', '已恢复');
  }

  function looksLikeLatex(sourceText) {
    const s = (sourceText || '').trim();
    if (!s || s.length > 800) return false;
    if (/https?:|www\.|@|\.com|\.cn/i.test(s)) return false;
    if (/\\[a-zA-Z]+/.test(s)) return true;
    if (/[_^]\{|[_^][0-9a-zA-Z]/.test(s)) return true;
    if (/=/.test(s) && (/\\/.test(s) || /[_^]/.test(s) || /d[yYxXuU]\b|dy\/dx|dx\/dt|d\^2|∂|∇/.test(s))) {
      return true;
    }
    if (/[∫∑∏√∞≤≥≠≈∂∇]/.test(s)) return true;
    return false;
  }

  function extractBalanced(text, openChar, closeChar, startIdx) {
    if (text[startIdx] !== openChar) return null;
    let depth = 0;
    for (let i = startIdx; i < text.length; i++) {
      const ch = text[i];
      if (ch === '\\' && i + 1 < text.length) {
        i++;
        continue;
      }
      if (ch === openChar) depth++;
      else if (ch === closeChar) {
        depth--;
        if (depth === 0) {
          return { start: startIdx, end: i, inner: text.slice(startIdx + 1, i) };
        }
      }
    }
    return null;
  }

  function convertBalancedPairs(text, openChar, closeChar, onMatch) {
    let out = '';
    let i = 0;
    while (i < text.length) {
      if (text[i] === openChar) {
        const pair = extractBalanced(text, openChar, closeChar, i);
        if (pair && looksLikeLatex(pair.inner)) {
          out += onMatch(pair.inner);
          i = pair.end + 1;
          continue;
        }
      }
      out += text[i];
      i++;
    }
    return out;
  }

  /**
   * 保护代码块，并把模型常见公式写法抽成占位符，避免 Markdown 破坏 `_` / `^`。
   * 支持: $ $ / $$ $$ / \( \) / \[ \] / (公式) / [公式] / （公式） / 裸公式行
   */
  function normalizeAndProtect(text) {
    let source = text || '';
    const codeSlots = [];
    source = source.replace(/```[\s\S]*?```|`[^`\n]+`/g, (match) => {
      const key = '@@CODE' + codeSlots.length + '@@';
      codeSlots.push(match);
      return key;
    });

    const mathSlots = [];
    const stash = (inner, display) => {
      const key = '@@MATH' + mathSlots.length + '@@';
      mathSlots.push({ inner: String(inner || '').trim(), display: !!display });
      return key;
    };

    source = source.replace(/\$\$([\s\S]+?)\$\$/g, (_, inner) => stash(inner, true));
    source = source.replace(/\\\[([\s\S]+?)\\\]/g, (_, inner) => stash(inner, true));
    source = source.replace(/\\\(([\s\S]+?)\\\)/g, (_, inner) => stash(inner, false));
    source = source.replace(/\$([^$\n]+?)\$/g, (_, inner) => stash(inner, false));
    source = source.replace(/（([^）]{1,400})）/g, (match, inner) =>
      looksLikeLatex(inner) ? stash(inner, false) : match);

    source = convertBalancedPairs(source, '[', ']', (inner) => stash(inner, true));
    source = convertBalancedPairs(source, '(', ')', (inner) => stash(inner, false));

    source = source.replace(/(^|\n)([ \t]*\\[a-zA-Z][^\n]{0,500})(?=\n|$)/g, (match, lead, body) => {
      const trimmed = body.trim();
      if (!looksLikeLatex(trimmed)) return match;
      if (/[一-鿿]{6,}/.test(trimmed)) return match;
      return lead + stash(trimmed, true);
    });

    return { text: source, mathSlots, codeSlots };
  }

  function renderLatexHtml(inner, display) {
    if (window.katex && typeof window.katex.renderToString === 'function') {
      try {
        return window.katex.renderToString(inner, {
          displayMode: !!display,
          throwOnError: false,
          strict: 'ignore',
          trust: false
        });
      } catch (_) {
        // fall through
      }
    }
    const escaped = inner
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;');
    return display ? ('$$' + escaped + '$$') : ('$' + escaped + '$');
  }

  function renderDiagramBlocks(root) {
    if (!root || !window.mermaid) return;
    var blocks = root.querySelectorAll('pre code.language-mermaid, pre code.language-mm');
    if (!blocks.length) return;
    Array.from(blocks).forEach(function (codeBlock) {
      var pre = codeBlock.parentElement;
      if (!pre || pre.dataset.mermaidRendered === '1') return;
      var code = (codeBlock.textContent || '').trim();
      if (!code) return;
      pre.dataset.mermaidRendered = '1';
      var id = 'mermaid-' + Math.random().toString(36).slice(2, 9);
      mermaid.render(id, code).then(function (result) {
        var container = document.createElement('div');
        container.className = 'playground-mermaid';
        container.innerHTML = result.svg;
        pre.replaceWith(container);
      }).catch(function (err) {
        pre.dataset.mermaidRendered = '0';
        pre.classList.add('playground-mermaid-failed');
        var errNote = document.createElement('div');
        errNote.className = 'playground-mermaid-error';
        errNote.textContent = 'Mermaid 渲染失败: ' + (err.message || err);
        pre.insertAdjacentElement('afterend', errNote);
      });
    });
  }

  function renderMath(root) {
    if (!root || !window.renderMathInElement) return;
    try {
      renderMathInElement(root, {
        delimiters: [
          { left: '$$', right: '$$', display: true },
          { left: '\\[', right: '\\]', display: true },
          { left: '$', right: '$', display: false },
          { left: '\\(', right: '\\)', display: false }
        ],
        throwOnError: false,
        strict: 'ignore',
        trust: false,
        ignoredTags: ['script', 'noscript', 'style', 'textarea', 'pre', 'code']
      });
    } catch (_) {
      // 流式未闭合公式时忽略
    }
  }

  function renderMarkdown(text) {
    const protectedData = normalizeAndProtect(text || '');
    let sourceText = protectedData.text;
    sourceText = sourceText.replace(/@@CODE(\d+)@@/g, (_, idx) =>
      protectedData.codeSlots[Number(idx)] || '');

    let html;
    if (!window.marked) {
      const pre = document.createElement('pre');
      pre.className = 'playground-plain';
      pre.textContent = sourceText;
      html = pre.outerHTML;
    } else {
      html = marked.parse(sourceText);
    }

    // Markdown 后再填回公式 HTML，避免 marked 吃掉下划线/反斜杠
    html = html.replace(/@@MATH(\d+)@@/g, (_, idx) => {
      const item = protectedData.mathSlots[Number(idx)];
      if (!item) return '';
      return renderLatexHtml(item.inner, item.display);
    });

    return window.DOMPurify
      ? DOMPurify.sanitize(html, {
          ADD_TAGS: [
            'math', 'annotation', 'semantics', 'mrow', 'mi', 'mo', 'mn',
            'msup', 'msub', 'msubsup', 'mfrac', 'msqrt', 'mroot', 'mtable',
            'mtr', 'mtd', 'mspace', 'mtext', 'mover', 'munder', 'munderover',
            'span', 'svg', 'g', 'path', 'rect', 'circle', 'ellipse', 'line',
            'polyline', 'polygon', 'text', 'tspan', 'title', 'desc', 'defs',
            'use', 'marker', 'linearGradient', 'radialGradient', 'stop',
            'clipPath', 'filter', 'pattern', 'foreignObject'
          ],
          ADD_ATTR: ['class', 'style', 'aria-hidden', 'focusable', 'role', 'xmlns',
            'd', 'viewBox', 'fill', 'stroke', 'stroke-width', 'stroke-linecap',
            'stroke-linejoin', 'transform', 'cx', 'cy', 'r', 'rx', 'ry',
            'x', 'y', 'x1', 'y1', 'x2', 'y2', 'width', 'height',
            'font-size', 'font-family', 'font-weight', 'text-anchor',
            'dominant-baseline', 'marker-end', 'marker-start',
            'id', 'href', 'xlink:href', 'gradientUnits', 'gradientTransform',
            'offset', 'stop-color', 'stop-opacity', 'points', 'dx', 'dy',
            'textLength', 'lengthAdjust', 'opacity', 'stroke-dasharray',
            'stroke-dashoffset', 'clip-path', 'filterUnits',
            'requiredExtensions', 'systemLanguage', 'alignment-baseline',
            'preserveAspectRatio', 'overflow'
          ]
        })
      : html;
  }

  function thinkingPreview(text) {
    const compact = (text || '').replace(/\s+/g, ' ').trim();
    if (!compact) return '思考中…';
    return compact.length > 72 ? compact.slice(0, 72) + '…' : compact;
  }

  function createMessageNode(message, messageIndex) {
    const row = document.createElement('article');
    row.className = 'playground-message ' + message.role;
    if (message.pending) row.classList.add('is-streaming');
    if (messageIndex != null) row.dataset.messageIndex = String(messageIndex);

    const label = document.createElement('span');
    label.className = 'playground-message-role';
    label.textContent = message.role === 'user' ? '你' : '助手';

    if (message.role === 'assistant' && (message.reasoning || message.pending)) {
      const details = document.createElement('details');
      details.className = 'playground-thinking';
      if (message.pending && message.reasoning) details.open = true;
      const summary = document.createElement('summary');
      summary.className = 'playground-thinking-summary';
      summary.textContent = message.pending
        ? ('思考中 · ' + thinkingPreview(message.reasoning))
        : (message.reasoning ? '思考过程' : '等待首个 token…');
      const body = document.createElement('div');
      body.className = 'playground-thinking-body';
      body.textContent = message.reasoning || '模型尚未输出思考内容';
      details.append(summary, body);
      row.append(label, details);
    } else {
      row.append(label);
    }

    const content = document.createElement('div');
    content.className = 'playground-message-content';
    if (message.role === 'assistant') {
      content.classList.add('markdown-body');
      if (message.images && message.images.length) {
        const gallery = document.createElement('div');
        gallery.className = 'playground-image-gallery';
        message.images.forEach(img => {
          const figure = document.createElement('figure');
          figure.className = 'playground-image-item';
          const el = document.createElement('img');
          el.alt = 'generated';
          el.loading = 'lazy';
          if (img.url) {
            el.src = img.url;
          } else if (img.b64_json) {
            el.src = 'data:image/png;base64,' + img.b64_json;
          }
          figure.appendChild(el);
          if (img.revised_prompt) {
            const cap = document.createElement('figcaption');
            cap.textContent = img.revised_prompt;
            figure.appendChild(cap);
          }
          gallery.appendChild(figure);
        });
        content.appendChild(gallery);
        if (message.content) {
          const note = document.createElement('div');
          note.className = 'playground-image-meta';
          note.textContent = message.content;
          content.appendChild(note);
        }
      } else if (message.content) {
        content.innerHTML = renderMarkdown(message.content);
        renderMath(content);
        renderDiagramBlocks(content);
      } else if (message.pending) {
        content.innerHTML = '<span class="playground-typing">生成中<span class="playground-typing-dots"></span></span>';
      } else {
        content.textContent = '';
      }
    } else {
      content.classList.add('markdown-body');
      if (message.content) {
        content.innerHTML = renderMarkdown(message.content);
        renderMath(content);
        renderDiagramBlocks(content);
      }
    }
    row.append(content);

    if (!message.pending && messageIndex != null
        && (message.role === 'user' || message.role === 'assistant')) {
      const actions = document.createElement('div');
      actions.className = 'playground-message-actions';
      const copyBtn = document.createElement('button');
      copyBtn.type = 'button';
      copyBtn.className = 'btn btn-ghost btn-sm playground-msg-copy';
      copyBtn.textContent = '复制';
      copyBtn.title = '复制 Markdown';
      copyBtn.dataset.messageIndex = String(messageIndex);
      actions.appendChild(copyBtn);
      if (message.role === 'assistant') {
        const retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'btn btn-ghost btn-sm playground-msg-retry';
        retryBtn.textContent = '重试';
        retryBtn.disabled = state.pending;
        retryBtn.dataset.messageIndex = String(messageIndex);
        actions.appendChild(retryBtn);
      }
      row.append(actions);
    }
    return row;
  }

  function markdownFromMessage(message) {
    if (!message) return '';
    const parts = [];
    if (typeof message.content === 'string' && message.content) {
      parts.push(message.content);
    }
    if (Array.isArray(message.images) && message.images.length) {
      message.images.forEach(img => {
        if (img.url) {
          parts.push('![](' + img.url + ')');
        } else if (img.b64_json) {
          parts.push('![image](data:image/png;base64,' + img.b64_json + ')');
        }
        if (img.revised_prompt) parts.push(img.revised_prompt);
      });
    }
    return parts.join('\n\n');
  }

  function copyMessageMarkdown(messageIndex, btn) {
    const message = state.messages[messageIndex];
    const text = markdownFromMessage(message);
    if (!text) {
      if (window.GW && typeof window.GW.toast === 'function') window.GW.toast('无可复制内容');
      return;
    }
    const done = () => {
      if (btn) {
        const prev = btn.textContent;
        btn.textContent = '已复制';
        btn.classList.add('is-copied');
        setTimeout(() => {
          btn.textContent = prev;
          btn.classList.remove('is-copied');
        }, 1200);
      }
      if (window.GW && typeof window.GW.toast === 'function') window.GW.toast('已复制 Markdown');
    };
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(done).catch(() => fallbackCopy(text, done));
    } else {
      fallbackCopy(text, done);
    }
  }

  function fallbackCopy(text, onOk) {
    try {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.setAttribute('readonly', '');
      ta.style.position = 'fixed';
      ta.style.left = '-9999px';
      document.body.appendChild(ta);
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      if (ok) {
        if (onOk) onOk();
      } else if (window.GW && typeof window.GW.toast === 'function') {
        window.GW.toast('复制失败');
      }
    } catch (_) {
      if (window.GW && typeof window.GW.toast === 'function') window.GW.toast('复制失败');
    }
  }

  let renderFrame = 0;

  /**
   * 流式增量渲染：只改当前这条消息的 DOM，不重建整个对话。
   * 全量 render() 会对每条历史消息重跑 marked/KaTeX/Mermaid，按分片调用即 O(n²)；
   * KaTeX/Mermaid 留到结束时由 finally 里的 render() 一次性补齐（中途的半截语法本也渲染不出）。
   */
  function scheduleStreamRender(message) {
    if (renderFrame) return;
    renderFrame = requestAnimationFrame(() => {
      renderFrame = 0;
      const row = messages.querySelector('.playground-message.is-streaming');
      const body = row && row.querySelector('.playground-message-content');
      if (!body) { render(); return; }  // 结构还没建起来：退回全量
      if (message.content) {
        body.innerHTML = renderMarkdown(message.content);
      }
      const think = row.querySelector('.playground-thinking');
      if (think && message.reasoning) {
        think.querySelector('.playground-thinking-summary').textContent =
          '思考中 · ' + thinkingPreview(message.reasoning);
        think.querySelector('.playground-thinking-body').textContent = message.reasoning;
        think.open = true;
      }
      messages.scrollTop = messages.scrollHeight;
    });
  }

  function render() {
    // 全量渲染优先于排队中的增量帧，避免结束后多跑一次旧状态
    if (renderFrame) { cancelAnimationFrame(renderFrame); renderFrame = 0; }
    empty.hidden = state.messages.length > 0;
    messages.querySelectorAll('.playground-message, .playground-error').forEach(node => node.remove());
    state.messages.forEach((message, index) => messages.appendChild(createMessageNode(message, index)));
    if (state.error) {
      const error = document.createElement('div');
      error.className = 'playground-error';
      const text = document.createElement('div');
      text.className = 'playground-error-text';
      text.textContent = state.error;
      error.appendChild(text);
      const retryBtn = document.createElement('button');
      retryBtn.type = 'button';
      retryBtn.className = 'btn btn-ghost btn-sm playground-error-retry';
      retryBtn.textContent = '重试';
      retryBtn.disabled = state.pending;
      error.appendChild(retryBtn);
      messages.appendChild(error);
    }
    clear.disabled = state.pending || state.messages.length === 0;
    retry.disabled = state.pending
      || !state.messages.some(message => message.role === 'assistant' && !message.pending);
    messages.scrollTop = messages.scrollHeight;
    if (!state.pending) schedulePersist();
  }

  function payloadFromHistory(history) {
    const payload = {
      model: model.value,
      stream: true,
      temperature: Number(temperature.value),
      maxTokens: Number(maxTokens.value),
      systemPrompt: systemPrompt.value,
      messages: history.map(item => ({ role: item.role, content: item.content }))
    };
    if (source.value === 'channel') payload.channelId = Number(channel.value);
    return payload;
  }

  function imagePayloadFromHistory(history) {
    const lastUser = [...history].reverse().find(item => item.role === 'user');
    // 与 grok2api 可用 curl 对齐：response_format=url，不强制 size
    return {
      model: model.value,
      channelId: Number(channel.value),
      prompt: lastUser ? lastUser.content : '',
      n: 1,
      response_format: 'url'
    };
  }

  function extractErrorMessage(raw, statusCode) {
    const text = (raw || '').trim();
    if (!text) return '请求失败 (' + statusCode + ')';
    // Cloudflare / 网关 HTML 错误页：勿整页塞进气泡
    if (/^<!DOCTYPE/i.test(text) || /^<html/i.test(text)) {
      const host = (text.match(/utm_campaign=([a-zA-Z0-9._-]+)/) || [])[1]
        || (text.match(/Host\s*<\/h3>[\s\S]*?truncate">([^<]+)/i) || [])[1]
        || '';
      const title = (text.match(/<title>([^<]+)<\/title>/i) || [])[1] || 'Bad gateway';
      return '上游返回 HTML 错误页 (' + statusCode + ')'
        + (host ? ' · host=' + host : '')
        + ' · ' + title.replace(/\s+/g, ' ').trim()
        + '（请到请求日志核对实际 channel / baseUrl，勿被 HTML 中其它域名误导）';
    }
    try {
      const body = JSON.parse(text);
      return body?.error?.message || ('请求失败 (' + statusCode + ')');
    } catch (_) {
      return text.length > 400 ? (text.slice(0, 400) + '…') : text;
    }
  }

  function retryFromAssistantIndex(assistantIndex) {
    if (state.pending || assistantIndex == null || assistantIndex < 0) return;
    if (state.messages[assistantIndex]?.role !== 'assistant') return;
    state.messages.splice(assistantIndex, 1);
    state.error = null;
    render();
    persistSnapshot();
    send();
  }

  function retryLastAssistant() {
    if (state.pending) return;
    const lastAssistant = state.messages.map(item => item.role).lastIndexOf('assistant');
    if (lastAssistant < 0) {
      // 仅有 user 消息失败：直接重发
      if (state.messages.some(m => m.role === 'user')) {
        state.error = null;
        render();
        send();
      }
      return;
    }
    retryFromAssistantIndex(lastAssistant);
  }

  function applyDelta(message, chunk) {
    if (!chunk || typeof chunk !== 'object') return;
    const choice = chunk.choices && chunk.choices[0];
    const delta = choice?.delta || {};
    const reasoning = delta.reasoning_content || delta.reasoning || delta.thinking;
    if (typeof reasoning === 'string' && reasoning) {
      message.reasoning = (message.reasoning || '') + reasoning;
    }
    if (typeof delta.content === 'string' && delta.content) {
      message.content = (message.content || '') + delta.content;
    }
  }

  async function consumeSse(response, onEvent) {
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      buffer = buffer.replace(/\r\n/g, '\n');
      let split;
      while ((split = buffer.indexOf('\n\n')) >= 0) {
        const frame = buffer.slice(0, split);
        buffer = buffer.slice(split + 2);
        const dataLines = frame.split('\n')
          .filter(line => line.startsWith('data:'))
          .map(line => line.slice(5).trimStart());
        if (!dataLines.length) continue;
        const data = dataLines.join('\n');
        if (!data || data === '[DONE]') {
          if (data === '[DONE]') return;
          continue;
        }
        try {
          onEvent(JSON.parse(data));
        } catch (_) {
          // 忽略非 JSON 帧
        }
      }
    }
  }

  function stopGeneration() {
    if (state.abortController) state.abortController.abort();
  }

  async function send() {
    if (state.pending || !model.value) return;
    if (isImageMode()) {
      await sendImage();
      return;
    }

    const history = state.messages
      .filter(item => !item.pending)
      .map(item => ({ role: item.role, content: item.content }));
    const assistant = { role: 'assistant', content: '', reasoning: '', pending: true };
    state.messages.push(assistant);
    state.pending = true;
    state.error = null;
    state.abortController = new AbortController();
    input.disabled = true;
    setSubmitMode('stop');
    setStatus('warning', '生成中');
    render();

    try {
      const response = await fetch(chatEndpoint, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'text/event-stream'
        },
        body: JSON.stringify(payloadFromHistory(history)),
        signal: state.abortController.signal
      });

      if (!response.ok) {
        const raw = await response.text();
        throw new Error(extractErrorMessage(raw, response.status));
      }

      const contentType = response.headers.get('content-type') || '';
      if (contentType.includes('text/event-stream') && response.body) {
        await consumeSse(response, chunk => {
          applyDelta(assistant, chunk);
          scheduleStreamRender(assistant);
        });
      } else {
        const body = await response.json().catch(() => ({}));
        const content = body?.choices?.[0]?.message?.content;
        if (typeof content !== 'string' || !content) {
          throw new Error('响应中没有可显示的文本');
        }
        assistant.content = content;
      }

      assistant.pending = false;
      if (!assistant.content && !assistant.reasoning) {
        throw new Error('响应中没有可显示的文本');
      }
      setStatus('healthy', '完成');
    } catch (error) {
      if (error.name === 'AbortError') {
        assistant.pending = false;
        if (!assistant.content) assistant.content = '（已中断）';
        setStatus('disabled', '已中断');
      } else {
        state.messages = state.messages.filter(item => item !== assistant);
        setStatus('disabled', '失败');
        state.error = error.message || '请求失败';
      }
    } finally {
      state.pending = false;
      state.abortController = null;
      input.disabled = false;
      setSubmitMode('send');
      input.focus();
      render();
      persistSnapshot();
    }
  }

  async function sendImage() {
    if (state.pending || !model.value || !channel.value) return;
    const history = state.messages
      .filter(item => !item.pending)
      .map(item => ({ role: item.role, content: item.content }));
    const assistant = { role: 'assistant', content: '', reasoning: '', images: [], pending: true };
    state.messages.push(assistant);
    state.pending = true;
    state.error = null;
    state.abortController = new AbortController();
    input.disabled = true;
    setSubmitMode('stop');
    setStatus('warning', '生图中');
    render();

    try {
      const response = await fetch(imageEndpoint, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Accept': 'application/json'
        },
        body: JSON.stringify(imagePayloadFromHistory(history)),
        signal: state.abortController.signal
      });
      if (!response.ok) {
        const raw = await response.text();
        throw new Error(extractErrorMessage(raw, response.status));
      }
      const body = await response.json();
      const images = Array.isArray(body.images) ? body.images : [];
      if (!images.length) {
        throw new Error(body.rawBody
          ? ('上游未返回图片: ' + String(body.rawBody).slice(0, 200))
          : '上游未返回图片');
      }
      assistant.images = images.map(img => ({
        url: img.url || '',
        b64_json: img.b64_json || '',
        revised_prompt: img.revised_prompt || ''
      }));
      const meta = [];
      if (body.latencyMs != null) meta.push(body.latencyMs + ' ms');
      if (body.requestUrl) meta.push(body.requestUrl);
      if (body.channelName) meta.push(body.channelName);
      assistant.content = meta.join(' · ');
      assistant.pending = false;
      setStatus('healthy', '完成');
    } catch (error) {
      if (error.name === 'AbortError') {
        assistant.pending = false;
        if (!assistant.content && !(assistant.images && assistant.images.length)) {
          assistant.content = '（已中断）';
        }
        setStatus('disabled', '已中断');
      } else {
        state.messages = state.messages.filter(item => item !== assistant);
        setStatus('disabled', '失败');
        state.error = error.message || '请求失败';
      }
    } finally {
      state.pending = false;
      state.abortController = null;
      input.disabled = false;
      setSubmitMode('send');
      input.focus();
      render();
      persistSnapshot();
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    if (state.pending) {
      stopGeneration();
      return;
    }
    const content = input.value.trim();
    if (!content || !model.value) return;
    if (isImageMode() && !channel.value) return;
    state.error = null;
    state.messages.push({ role: 'user', content });
    input.value = '';
    render();
    persistSnapshot();
    send();
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      form.requestSubmit();
    }
  });
  source.addEventListener('change', () => {
    syncSource(null, model.value);
    schedulePersist();
  });
  channel.addEventListener('change', () => {
    syncModels(model.value);
    schedulePersist();
  });
  model.addEventListener('change', () => {
    syncSelection();
    schedulePersist();
  });
  temperature.addEventListener('input', () => {
    temperatureValue.textContent = Number(temperature.value).toFixed(1);
    schedulePersist();
  });
  maxTokens.addEventListener('change', schedulePersist);
  systemPrompt.addEventListener('change', schedulePersist);
  clear.addEventListener('click', () => {
    if (state.pending) stopGeneration();
    state.messages = [];
    state.error = null;
    setStatus('disabled', '就绪');
    render();
    try { localStorage.removeItem(STORAGE_KEY); } catch (_) { /* ignore */ }
  });
  retry.addEventListener('click', () => retryLastAssistant());
  messages.addEventListener('click', event => {
    const target = event.target;
    if (!(target instanceof Element)) return;
    const copyBtn = target.closest('.playground-msg-copy');
    if (copyBtn) {
      const idx = Number(copyBtn.dataset.messageIndex);
      if (!Number.isNaN(idx)) copyMessageMarkdown(idx, copyBtn);
      return;
    }
    const msgBtn = target.closest('.playground-msg-retry');
    if (msgBtn) {
      const idx = Number(msgBtn.dataset.messageIndex);
      if (!Number.isNaN(idx)) retryFromAssistantIndex(idx);
      return;
    }
    if (target.closest('.playground-error-retry')) {
      retryLastAssistant();
    }
  });

  const snapshot = loadSnapshot();
  if (snapshot) {
    applySnapshot(snapshot);
  } else {
    syncSource();
  }
  setSubmitMode('send');
  render();
  input.focus();
})();
