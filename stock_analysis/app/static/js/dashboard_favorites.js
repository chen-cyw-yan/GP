/**
 * K 线 / ICT 等仪表盘共用收藏（localStorage 互通）
 */
(function (global) {
  const STORAGE_KEY = "kline_dashboard_favorites_v1";

  const STRATEGY_LABELS = {
    pullup: "拉升试盘策列",
    recentSpike: "近期试盘（近7日≥2次）",
    recent_spike: "近期试盘（近7日≥2次）",
    startup: "启动策列",
    search: "检索",
    manual: "手动加载",
    favorite: "收藏列表",
    ict_pullup: "试盘信号股池",
  };

  const listeners = [];

  function escapeHtml(text) {
    const d = document.createElement("div");
    d.textContent = text;
    return d.innerHTML;
  }

  function load() {
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (!raw) return [];
      const arr = JSON.parse(raw);
      return Array.isArray(arr) ? arr : [];
    } catch (e) {
      return [];
    }
  }

  function save(items) {
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(items));
      notifyChange();
      return true;
    } catch (e) {
      return false;
    }
  }

  function notifyChange() {
    listeners.forEach(function (fn) {
      try {
        fn();
      } catch (e) {
        /* ignore */
      }
    });
    global.dispatchEvent(new CustomEvent("dashboard-favorites-changed"));
  }

  function add(entry) {
    const code = String(entry.code || "").trim();
    if (!code) return false;
    const rest = load().filter(function (x) {
      return x.code !== code;
    });
    rest.unshift({
      code: code,
      name: entry.name || code,
      strategyLabel: entry.strategyLabel || "其他",
      addedAt: entry.addedAt || new Date().toISOString().slice(0, 10),
    });
    return save(rest);
  }

  function remove(code) {
    const next = load().filter(function (x) {
      return x.code !== code;
    });
    return save(next);
  }

  function labelForSource(source) {
    return STRATEGY_LABELS[source] || "其他";
  }

  /**
   * @param {HTMLElement} container
   * @param {{ getActiveCode: function, onSelect: function(entry) }} options
   */
  function render(container, options) {
    if (!container) return;
    const getActiveCode = options.getActiveCode || function () {
      return null;
    };
    const onSelect = options.onSelect || function () {};

    const items = load();
    container.innerHTML = "";
    if (!items.length) {
      const empty = document.createElement("div");
      empty.className = "fav-empty";
      empty.textContent = "暂无收藏";
      container.appendChild(empty);
      return;
    }

    const activeCode = getActiveCode();
    items.forEach(function (entry) {
      const card = document.createElement("div");
      card.className = "fav-item";
      if (activeCode && entry.code === activeCode) {
        card.classList.add("active");
      }
      card.dataset.code = entry.code;
      card.tabIndex = 0;
      card.setAttribute("role", "button");
      const dateStr = entry.addedAt
        ? String(entry.addedAt).slice(0, 10)
        : "—";
      card.innerHTML =
        '<div class="fav-item-head">' +
        '<span class="fav-name">' +
        escapeHtml(entry.name || entry.code || "") +
        '</span><button type="button" class="fav-remove" aria-label="移除">×</button></div>' +
        '<div class="fav-meta"><span class="fav-strategy">' +
        escapeHtml(entry.strategyLabel || "—") +
        "</span> · " +
        escapeHtml(dateStr) +
        "</div>";
      const rm = card.querySelector(".fav-remove");
      rm.addEventListener("click", function (ev) {
        ev.preventDefault();
        ev.stopPropagation();
        remove(entry.code);
        render(container, options);
        if (options.onRemove) options.onRemove(entry);
      });
      card.addEventListener("click", function (ev) {
        if (ev.target.closest(".fav-remove")) return;
        onSelect(entry);
      });
      card.addEventListener("keydown", function (ev) {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          onSelect(entry);
        }
      });
      container.appendChild(card);
    });
  }

  function onChange(fn) {
    listeners.push(fn);
    return function () {
      const idx = listeners.indexOf(fn);
      if (idx >= 0) listeners.splice(idx, 1);
    };
  }

  global.addEventListener("storage", function (ev) {
    if (ev.key === STORAGE_KEY) notifyChange();
  });

  global.DashboardFavorites = {
    STORAGE_KEY: STORAGE_KEY,
    STRATEGY_LABELS: STRATEGY_LABELS,
    load: load,
    save: save,
    add: add,
    remove: remove,
    render: render,
    onChange: onChange,
    labelForSource: labelForSource,
  };
})(window);
