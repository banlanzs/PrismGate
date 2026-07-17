(function () {
    'use strict';
    const pageSize = 25;
    let prices = [];
    let page = 1;
    const search = document.getElementById('price-search');
    const provider = document.getElementById('price-provider');
    const body = document.getElementById('price-table-body');
    const count = document.getElementById('price-count');
    const updated = document.getElementById('price-updated');

    function escape(value) { return String(value == null ? '' : value).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); }
    function money(value) { return value == null ? '—' : '$' + Number(value).toLocaleString('en-US', { maximumFractionDigits: 4 }); }
    function context(value) { return value == null ? '—' : GW.fmt(value); }
    function filtered() {
        const keyword = search.value.trim().toLowerCase();
        return prices.filter(item => (!provider.value || item.providerId === provider.value)
            && (!keyword || (item.providerName + ' ' + item.modelName + ' ' + item.modelId).toLowerCase().includes(keyword)));
    }
    function render() {
        const rows = filtered();
        const pages = Math.max(1, Math.ceil(rows.length / pageSize));
        page = Math.min(page, pages);
        const slice = rows.slice((page - 1) * pageSize, page * pageSize);
        count.textContent = '共 ' + rows.length.toLocaleString() + ' 个模型';
        body.innerHTML = slice.map(item => '<tr><td><strong>' + escape(item.providerName) + '</strong></td><td><div class="price-model-name">' + escape(item.modelName) + '</div><code>' + escape(item.modelId) + '</code></td><td>' + money(item.input) + '</td><td>' + money(item.output) + '</td><td>' + money(item.cacheRead) + '</td><td>' + money(item.cacheWrite) + '</td><td>' + context(item.contextLimit) + '</td></tr>').join('')
            || '<tr><td colspan="7" class="price-empty">未找到匹配的模型价格</td></tr>';
        document.getElementById('price-page').textContent = page + ' / ' + pages;
        document.getElementById('price-prev').disabled = page === 1;
        document.getElementById('price-next').disabled = page === pages;
    }
    function populateProviders() {
        const selected = provider.value;
        const providers = [...new Map(prices.map(item => [item.providerId, item.providerName])).entries()];
        provider.innerHTML = '<option value="">全部服务商</option>' + providers.map(item => '<option value="' + escape(item[0]) + '">' + escape(item[1]) + '</option>').join('');
        provider.value = selected;
    }
    const STORAGE_KEY = 'gw-prices-data';
    const STORAGE_TIME_KEY = 'gw-prices-time';

    function applyData(data, sourceLabel) {
        prices = data.prices || [];
        populateProviders();
        updated.textContent = '数据来源：models.dev · ' + sourceLabel;
        page = 1;
        render();
    }

    function load(refresh) {
        // 非强制刷新时优先读 localStorage（用户手动清 cookie/storage 才失效）
        if (!refresh) {
            try {
                const cached = localStorage.getItem(STORAGE_KEY);
                const cachedTime = localStorage.getItem(STORAGE_TIME_KEY);
                if (cached) {
                    const data = JSON.parse(cached);
                    if (data && Array.isArray(data.prices) && data.prices.length > 0) {
                        applyData(data, '本地缓存' + (cachedTime ? ' · ' + cachedTime : ''));
                        return;
                    }
                }
            } catch (e) { /* ignore corrupt cache */ }
        }
        count.textContent = '正在加载目录…';
        fetch('/api/model-prices' + (refresh ? '?refresh=true' : ''), { cache: 'no-store' })
            .then(response => { if (!response.ok) throw new Error(); return response.json(); })
            .then(data => {
                // 持久化到 localStorage，仅手动刷新或清 cookie 时覆盖
                try {
                    localStorage.setItem(STORAGE_KEY, JSON.stringify({ prices: data.prices || [] }));
                    localStorage.setItem(STORAGE_TIME_KEY, new Date().toLocaleString('zh-CN', { hour12: false }));
                } catch (e) { /* storage full / private mode */ }
                applyData(data, data.cached ? '缓存数据' : '刚刚更新');
            })
            .catch(() => {
                // 网络失败时尝试回退到本地缓存
                try {
                    const cached = localStorage.getItem(STORAGE_KEY);
                    if (cached) {
                        const data = JSON.parse(cached);
                        if (data && Array.isArray(data.prices) && data.prices.length > 0) {
                            applyData(data, '本地缓存（离线）');
                            return;
                        }
                    }
                } catch (e) { /* ignore */ }
                body.innerHTML = '<tr><td colspan="7" class="price-empty">价格目录暂时不可用，请稍后重试</td></tr>';
                count.textContent = '加载失败';
                updated.textContent = '';
            });
    }
    search.addEventListener('input', () => { page = 1; render(); });
    provider.addEventListener('change', () => { page = 1; render(); });
    document.getElementById('price-prev').addEventListener('click', () => { page--; render(); });
    document.getElementById('price-next').addEventListener('click', () => { page++; render(); });
    document.getElementById('price-refresh').addEventListener('click', () => load(true));
    load(false);
}());
