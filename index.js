// ================================
// Vertex 429 Auto Retry — 自定义版 429 自动重试扩展 v1.1
//
// v1.2 修复：ERROR_PATTERN 正则扩大覆盖范围，兼容 "Resource exhausted"(空格)、
// "status 429"(纯文本)等非 JSON 格式的报错文本，不再只认 RESOURCE_EXHAUSTED(下划线)
// 和 "code":429 这种严格 JSON 写法。
//
// v1.1 修复：TauriTavern 在开启流式传输时，后端经常先返回 HTTP 200
// (Content-Type: text/event-stream)，再把上游 Vertex AI 的 429 限流错误
// 包在 SSE 数据流内容里发回来，最后由前端的 tryParseStreamingError 解析
// 弹窗报错。v1.0 只判断了外层 response.status === 429，检测不到这种“壳是
// 200、内容是 429”的情况，导致没有触发重试。
//
// 这一版除了保留对直接 429 状态码的判断，还会在拿到响应后，用
// response.clone() 复制一份响应体，窥探前面一小段内容（不影响原始响应体
// 的可读性/可流式性），用正则匹配常见的限流/配额耗尽报错特征：
//   - "code":429 / "status":"RESOURCE_EXHAUSTED" / RESOURCE_EXHAUSTED
//   - 429 Too Many Requests
// 命中其一，就视为限流，按同样的退避策略重试；没命中就原样把未被消费过
// 的原始响应对象交还给调用方，保证真正的流式渲染不受影响。
// ================================
(function () {
    "use strict";

    const STORAGE_KEY = "vertex429retry_settings_v1";
    const DEFAULTS = {
        enabled: true,
        baseDelayMs: 2000,
        maxDelayMs: 30000,
        maxRetries: 8,
        urlFilter: "", // 空字符串 = 不过滤，拦截所有 POST 请求；可填正则片段，比如 "chat-completions/generate"
    };
    const PEEK_BYTE_LIMIT = 8192; // 探测响应体/流内容时最多读取的字节数，避免整段缓冲
    const ERROR_PATTERN = /resource[\s_]*exhausted|"code"\s*:\s*429|"status"\s*:\s*"RESOURCE_EXHAUSTED"|status[^a-zA-Z0-9]{0,4}429|429[^a-zA-Z0-9]{0,4}(too\s*many\s*requests|exhausted)|rate[\s_-]*limit|quota[\s_-]*exceeded/i;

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
        if (method !== "POST") return false;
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

    // 探测响应体/流内容的前一小段，判断里面是否藏着 429/限流报错。
    // 用 response.clone() 复制一份用于探测，绝不触碰/消费原始 response 的 body，
    // 这样调用方拿到的原始 response 依然是完整可读、可流式渲染的。
    async function peekForRateLimitSignature(response) {
        const contentType = (response.headers && response.headers.get && response.headers.get("content-type")) || "";
        const isTextLike =
            contentType.includes("json") ||
            contentType.includes("event-stream") ||
            contentType.includes("text");
        if (!isTextLike || !response.body) return false;

        let probe;
        try {
            probe = response.clone();
        } catch (error) {
            // 某些情况下 body 已被锁定导致 clone 失败，放弃探测，按未命中处理
            console.warn("[vertex429retry] response.clone() 失败，跳过内容探测：", error);
            return false;
        }

        const reader = probe.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let bytesRead = 0;
        let matched = false;
        try {
            while (bytesRead < PEEK_BYTE_LIMIT) {
                const { value, done } = await reader.read();
                if (done) break;
                bytesRead += value.byteLength;
                buffer += decoder.decode(value, { stream: true });
                if (ERROR_PATTERN.test(buffer)) {
                    matched = true;
                    break;
                }
            }
        } catch (error) {
            // 探测过程中的读取异常不影响主流程，按未命中处理
            console.warn("[vertex429retry] 探测响应内容时出错：", error);
        } finally {
            try {
                reader.cancel();
            } catch (error) {
                // 忽略
            }
        }
        return matched;
    }

    const originalFetch = window.fetch.bind(window);

    window.fetch = async function patchedFetch(input, init) {
        const url = typeof input === "string" ? input : (input && input.url) || "";
        const intercept = shouldIntercept(url, init || {});

        if (!intercept) {
            return originalFetch(input, init);
        }

        let attempt = 0;

        while (true) {
            let response;
            try {
                response = await originalFetch(input, init);
            } catch (networkError) {
                // 网络层面的异常（断网、DNS、TLS 握手失败等）不属于本扩展处理范围，
                // 直接向上抛出，避免掩盖真实的网络问题。
                throw networkError;
            }

            const isDirect429 = response.status === 429;
            const isEmbedded429 = !isDirect429 && (await peekForRateLimitSignature(response));
            const isRateLimited = isDirect429 || isEmbedded429;

            if (!isRateLimited) {
                if (attempt > 0) {
                    notify(`重试 ${attempt} 次后已恢复正常。`, "success");
                }
                return response; // 原始、未被消费过的 response，流式渲染不受影响
            }

            if (attempt >= settings.maxRetries) {
                notify(`已重试 ${attempt} 次仍为限流，达到上限，停止重试。`, "error");
                return response;
            }

            const retryAfterMs = isDirect429 ? parseRetryAfter(response) : null;
            const backoffMs = Math.min(
                settings.baseDelayMs * Math.pow(2, attempt),
                settings.maxDelayMs,
            );
            const delayMs = retryAfterMs != null ? retryAfterMs : backoffMs;

            attempt += 1;
            const reason = isDirect429 ? "HTTP 429" : "流/响应体内嵌 429";
            notify(`遇到限流(${reason})，第 ${attempt} 次重试，等待 ${(delayMs / 1000).toFixed(1)} 秒…`, "warning");

            try {
                if (response.body && !response.bodyUsed) {
                    await response.body.cancel();
                }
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
                <b>Vertex 429 自动重试 (v1.1)</b>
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
                    URL 过滤正则(留空=拦截所有 POST 请求；建议可填 chat-completions/generate)
                    <input type="text" id="v429_urlfilter" value="${settings.urlFilter}" placeholder="例如 chat-completions/generate" style="width:100%;"/>
                </label>
                <button id="v429_save" class="menu_button" style="margin-top:8px;">保存设置</button>
                <div style="font-size:11px;opacity:0.7;margin-top:6px;">
                    v1.2：探测响应体/SSE 流前 8KB 内容，宽松匹配 "Resource exhausted"、
                    "status 429"、RESOURCE_EXHAUSTED、"code":429、rate limit、quota exceeded 等
                    多种措辞的限流特征，命中同样触发重试。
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
        console.log("[vertex429retry] 扩展已加载(v1.2，含流内容探测+宽松报错匹配)，当前设置：", settings);
    }

    if (document.readyState === "complete" || document.readyState === "interactive") {
        setTimeout(init, 500);
    } else {
        document.addEventListener("DOMContentLoaded", () => setTimeout(init, 500));
    }
})();
