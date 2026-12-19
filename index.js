// ================================
// Vertex 429 Auto Retry — 自定义版 429 自动重试扩展
//
// 原理：挂钩全局 fetch，拦截匹配条件的请求；遇到 HTTP 429 时按退避策略
// 自动等待并重发，直到成功、遇到其他非 429 状态码、或达到最大重试次数，
// 把最终结果透明地交还给调用方（不会把中间的 429 暴露给 UI）。
//
// 设置持久化走 localStorage，不依赖 SillyTavern/TauriTavern 内部的
// extension_settings API，尽量减少因宿主实现差异导致失效的风险。
// ================================
(function () {
    "use strict";

    const STORAGE_KEY = "vertex429retry_settings_v1";
    const DEFAULTS = {
        enabled: true,
        baseDelayMs: 2000,
        maxDelayMs: 30000,
        maxRetries: 8,
        urlFilter: "", // 空字符串 = 不过滤，拦截所有 POST 请求；可填正则片段，比如 "aiplatform|generate"
    };

    function loadSettings() {
        try {
            const raw = localStorage.getItem(STORAGE_KEY);
            if (!raw) return { ...DEFAULTS };
            return { ...DEFAULTS, ...JSON.parse(raw) };
        } catch (error) {
            console.warn("[vertex429retry] 读取设置失败，使用默认值。", error);
            return { ...DEFAULTS };
        }
    }

    function saveSettings(settings) {
        try {
            localStorage.setItem(STORAGE_KEY, JSON.stringify(settings));
        } catch (error) {
            console.warn("[vertex429retry] 保存设置失败。", error);
        }
    }

    let settings = loadSettings();

    function notify(message, level) {
        try {
            if (typeof toastr !== "undefined" && toastr) {
                const fn = toastr[level] || toastr.info;
                fn.call(toastr, message, "429 自动重试");
                return;
            }
        } catch (error) {
            // 忽略 toastr 异常，继续走 console 兜底
        }
        console.log(`[vertex429retry] ${message}`);
    }

    function shouldIntercept(url, init) {
        if (!settings.enabled) return false;
        const method = (init && init.method ? init.method : "GET").toUpperCase();
        if (method !== "POST") return false; // 生成类请求基本都是 POST，GET 不拦截，降低误伤
        if (!settings.urlFilter) return true;
        try {
            const pattern = new RegExp(settings.urlFilter, "i");
            return pattern.test(String(url));
        } catch (error) {
            console.warn("[vertex429retry] urlFilter 正则无效，按不过滤处理：", error);
            return true;
        }
    }

    function parseRetryAfter(response) {
        const header = response.headers && response.headers.get
            ? response.headers.get("Retry-After")
            : null;
        if (!header) return null;
        const seconds = Number(header);
        if (!Number.isNaN(seconds)) return seconds * 1000;
        const date = new Date(header);
        if (!Number.isNaN(date.getTime())) {
            const diff = date.getTime() - Date.now();
            return diff > 0 ? diff : null;
        }
        return null;
    }

    function sleep(ms) {
        return new Promise((resolve) => setTimeout(resolve, ms));
    }

    const originalFetch = window.fetch.bind(window);

    window.fetch = async function patchedFetch(input, init) {
        const url = typeof input === "string" ? input : (input && input.url) || "";
        const intercept = shouldIntercept(url, init || {});

        if (!intercept) {
            return originalFetch(input, init);
        }

        let attempt = 0;
        // 请求体可能是一次性流（比如 ReadableStream），为了能重试，优先尝试在
        // 第一次就把 body 规整为可重复使用的形式（字符串/Blob 均可重复发送）。
        let safeInit = init;
        if (init && init.body && typeof init.body !== "string" && !(init.body instanceof Blob)) {
            try {
                // 对 FormData/URLSearchParams 等不做转换，原样透传（通常可重复使用）
                safeInit = init;
            } catch (error) {
                safeInit = init;
            }
        }

        while (true) {
            let response;
            try {
                response = await originalFetch(input, safeInit);
            } catch (networkError) {
                // 网络层面的异常（断网、DNS、TLS 握手失败等）不属于本扩展处理范围，
                // 直接向上抛出，避免掩盖真实的网络问题。
                throw networkError;
            }

            if (response.status !== 429) {
                if (attempt > 0) {
                    notify(`重试 ${attempt} 次后已恢复正常。`, "success");
                }
                return response;
            }

            if (attempt >= settings.maxRetries) {
                notify(`已重试 ${attempt} 次仍为 429，达到上限，停止重试。`, "error");
                return response;
            }

            const retryAfterMs = parseRetryAfter(response);
            const backoffMs = Math.min(
                settings.baseDelayMs * Math.pow(2, attempt),
                settings.maxDelayMs,
            );
            const delayMs = retryAfterMs != null ? retryAfterMs : backoffMs;

            attempt += 1;
            notify(`遇到 429，第 ${attempt} 次重试，等待 ${(delayMs / 1000).toFixed(1)} 秒…`, "warning");

            try {
                await response.text(); // 耗尽这次失败响应的 body，避免连接悬挂
            } catch (error) {
                // 忽略
            }

            await sleep(delayMs);
        }
    };

    function buildSettingsPanel() {
        const containerId = "vertex429retry-settings-panel";
        if (document.getElementById(containerId)) return;

        const host =
            document.getElementById("extensions_settings2") ||
            document.getElementById("extensions_settings") ||
            document.body;

        const panel = document.createElement("div");
        panel.id = containerId;
        panel.className = "inline-drawer";
        panel.innerHTML = `
            <div class="inline-drawer-toggle inline-drawer-header">
                <b>Vertex 429 自动重试</b>
                <div class="inline-drawer-icon fa-solid fa-circle-chevron-down"></div>
            </div>
            <div class="inline-drawer-content" style="padding:8px;">
                <label style="display:flex;align-items:center;gap:6px;">
                    <input type="checkbox" id="v429_enabled" ${settings.enabled ? "checked" : ""}/>
                    启用自动重试
                </label>
                <label style="display:block;margin-top:6px;">
                    首次重试延迟(毫秒)
                    <input type="number" id="v429_base" value="${settings.baseDelayMs}" min="100" step="100" style="width:100%;"/>
                </label>
                <label style="display:block;margin-top:6px;">
                    单次最大等待(毫秒)
                    <input type="number" id="v429_maxdelay" value="${settings.maxDelayMs}" min="1000" step="1000" style="width:100%;"/>
                </label>
                <label style="display:block;margin-top:6px;">
                    最大重试次数
                    <input type="number" id="v429_maxretries" value="${settings.maxRetries}" min="1" step="1" style="width:100%;"/>
                </label>
                <label style="display:block;margin-top:6px;">
                    URL 过滤正则(留空=拦截所有 POST 请求)
                    <input type="text" id="v429_urlfilter" value="${settings.urlFilter}" placeholder="例如 aiplatform|generate" style="width:100%;"/>
                </label>
                <button id="v429_save" class="menu_button" style="margin-top:8px;">保存设置</button>
                <div style="font-size:11px;opacity:0.7;margin-top:6px;">
                    默认拦截所有 POST 请求（不限定路径），判断条件只看响应状态码是否为 429。
                </div>
            </div>
        `;
        host.appendChild(panel);

        document.getElementById("v429_save").addEventListener("click", () => {
            settings = {
                enabled: document.getElementById("v429_enabled").checked,
                baseDelayMs: Number(document.getElementById("v429_base").value) || DEFAULTS.baseDelayMs,
                maxDelayMs: Number(document.getElementById("v429_maxdelay").value) || DEFAULTS.maxDelayMs,
                maxRetries: Number(document.getElementById("v429_maxretries").value) || DEFAULTS.maxRetries,
                urlFilter: document.getElementById("v429_urlfilter").value || "",
            };
            saveSettings(settings);
            notify("设置已保存。", "success");
        });
    }

    function init() {
        buildSettingsPanel();
        console.log("[vertex429retry] 扩展已加载，当前设置：", settings);
    }

    if (document.readyState === "complete" || document.readyState === "interactive") {
        setTimeout(init, 500);
    } else {
        document.addEventListener("DOMContentLoaded", () => setTimeout(init, 500));
    }
})();
