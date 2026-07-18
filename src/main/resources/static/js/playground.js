(function () {
  'use strict';

  const state = { messages: [], pending: false, error: null };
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

  function syncModels() {
    const values = source.value === 'channel'
      ? (selectedChannel()?.models || [])
      : playgroundGatewayModels;
    setOptions(model, values.map(value => ({ value, label: value })), '暂无可用模型');
    syncSelection();
  }

  function syncSource() {
    const fixed = source.value === 'channel';
    channelField.hidden = !fixed;
    if (fixed) {
      setOptions(channel, playgroundChannels.map(item => ({
        value: String(item.id),
        label: item.name || ('渠道 #' + item.id)
      })), '暂无可用渠道');
    }
    syncModels();
  }

  function syncSelection() {
    if (!model.value) {
      selection.textContent = '尚未选择模型';
      return;
    }
    const channelName = source.value === 'channel' ? selectedChannel()?.name : '自动调度';
    selection.textContent = model.value + ' · ' + channelName;
  }

  function setStatus(kind, label) {
    status.className = 'badge ' + kind;
    status.innerHTML = '<span class="dot"></span>' + label;
  }

  function render() {
    empty.hidden = state.messages.length > 0;
    messages.querySelectorAll('.playground-message, .playground-error').forEach(node => node.remove());
    state.messages.forEach(message => {
      const row = document.createElement('article');
      row.className = 'playground-message ' + message.role;
      const label = document.createElement('span');
      label.className = 'playground-message-role';
      label.textContent = message.role === 'user' ? '你' : '助手';
      const content = document.createElement('div');
      content.className = 'playground-message-content';
      content.textContent = message.content;
      row.append(label, content);
      messages.appendChild(row);
    });
    if (state.error) {
      const error = document.createElement('div');
      error.className = 'playground-error';
      error.textContent = state.error;
      messages.appendChild(error);
    }
    clear.disabled = state.pending || state.messages.length === 0;
    retry.disabled = state.pending || !state.messages.some(message => message.role === 'assistant');
    messages.scrollTop = messages.scrollHeight;
  }

  function responseText(body) {
    const content = body?.choices?.[0]?.message?.content;
    if (typeof content === 'string' && content) return content;
    throw new Error('响应中没有可显示的文本');
  }

  async function send() {
    if (state.pending || !model.value) return;
    state.pending = true;
    state.error = null;
    submit.disabled = true;
    input.disabled = true;
    setStatus('warning', '生成中');
    render();
    try {
      const payload = {
        model: model.value,
        temperature: Number(temperature.value),
        maxTokens: Number(maxTokens.value),
        systemPrompt: systemPrompt.value,
        messages: state.messages
      };
      if (source.value === 'channel') payload.channelId = Number(channel.value);
      const response = await fetch(chatEndpoint, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      const body = await response.json().catch(() => ({}));
      if (!response.ok) {
        throw new Error(body?.error?.message || ('请求失败 (' + response.status + ')'));
      }
      state.messages.push({ role: 'assistant', content: responseText(body) });
      setStatus('healthy', '完成');
    } catch (error) {
      setStatus('disabled', '失败');
      state.error = error.message || '请求失败';
    } finally {
      state.pending = false;
      submit.disabled = false;
      input.disabled = false;
      input.focus();
      render();
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    const content = input.value.trim();
    if (!content || state.pending || !model.value) return;
    state.error = null;
    state.messages.push({ role: 'user', content });
    input.value = '';
    render();
    send();
  });
  input.addEventListener('keydown', event => {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      form.requestSubmit();
    }
  });
  source.addEventListener('change', syncSource);
  channel.addEventListener('change', syncModels);
  model.addEventListener('change', syncSelection);
  temperature.addEventListener('input', () => {
    temperatureValue.textContent = Number(temperature.value).toFixed(1);
  });
  clear.addEventListener('click', () => {
    state.messages = [];
    state.error = null;
    setStatus('disabled', '就绪');
    render();
  });
  retry.addEventListener('click', () => {
    const lastAssistant = state.messages.map(item => item.role).lastIndexOf('assistant');
    if (lastAssistant < 0 || state.pending) return;
    state.messages.splice(lastAssistant, 1);
    render();
    send();
  });

  syncSource();
  render();
  input.focus();
})();
