(function () {
  const TRADING_DAYS = 30;
  const poolSelect = document.getElementById("stock-pool");
  const searchInput = document.getElementById("stock-search");
  const manualCode = document.getElementById("manual-code");
  const btnManual = document.getElementById("btn-load-manual");
  const sidebarNormal = document.getElementById("sidebar-normal");
  const sidebarSearch = document.getElementById("sidebar-search");
  const listPool = document.getElementById("list-pool");
  const listSearch = document.getElementById("list-search");
  const fpStockTitle = document.getElementById("fp-stock-title");
  const fpMeta = document.getElementById("fp-meta");
  const fpStatus = document.getElementById("fp-status");
  const loadModal = document.getElementById("fp-load-modal");
  const loadModalPanel = loadModal
    ? loadModal.querySelector(".fp-load-modal-panel")
    : null;
  const loadModalStock = document.getElementById("fp-load-modal-stock");
  const loadModalStatus = document.getElementById("fp-load-modal-status");
  const loadProgressBar = document.getElementById("fp-load-progress-bar");
  const footprintRoot = document.getElementById("footprint-root");
  const listFavorites = document.getElementById("list-favorites");
  const btnAddFavorite = document.getElementById("btn-add-favorite");
  const btnViewDaily = document.getElementById("btn-view-daily");
  const btnViewIntraday = document.getElementById("btn-view-intraday");

  const pagerPoolPrev = document.getElementById("pager-pool-prev");
  const pagerPoolNext = document.getElementById("pager-pool-next");
  const pagerPoolInfo = document.getElementById("pager-pool-info");
  const pagerPoolSize = document.getElementById("pager-pool-size");
  const pagerSearchPrev = document.getElementById("pager-search-prev");
  const pagerSearchNext = document.getElementById("pager-search-next");
  const pagerSearchInfo = document.getElementById("pager-search-info");
  const pagerSearchSize = document.getElementById("pager-search-size");

  let activeCode = null;
  let activeName = null;
  let lastFpSource = "pullup";
  let lastFavoriteStrategyLabel = null;
  let searchTimer = null;
  let viewMode = "daily";
  let loadToken = 0;

  const Fav = window.DashboardFavorites;

  const FP_SOURCE_LABELS = {
    pullup: "试盘信号股池",
    recent_spike: "近期试盘（近7日≥2次）",
    startup: "启动策列",
    search: "检索",
    manual: "手动加载",
    favorite: "收藏列表",
  };

  const poolState = {
    page: 1,
    pageSize: parseInt(pagerPoolSize.value, 10) || 10,
    total: 0,
    loading: false,
  };
  const searchState = {
    page: 1,
    pageSize: parseInt(pagerSearchSize.value, 10) || 10,
    total: 0,
    loading: false,
    query: "",
  };

  function setStatus(msg, isErr) {
    fpStatus.textContent = msg || "";
    fpStatus.classList.toggle("error", !!isErr);
  }

  function escapeHtml(s) {
    return String(s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function totalPages(total, pageSize) {
    if (total <= 0) return 1;
    return Math.ceil(total / pageSize);
  }

  function applyPagerUi(state, infoEl, prevEl, nextEl) {
    const tp = totalPages(state.total, state.pageSize);
    let p = state.page;
    if (p > tp) p = tp;
    if (p < 1) p = 1;
    state.page = p;
    infoEl.textContent =
      "第 " + state.page + " / " + tp + " 页 · 共 " + state.total + " 条";
    prevEl.disabled = state.page <= 1 || state.total === 0 || state.loading;
    nextEl.disabled = state.page >= tp || state.total === 0 || state.loading;
  }

  function turnoverLabel(it) {
    if (it.turnover == null || Number.isNaN(Number(it.turnover))) return "";
    return " · 换手 " + Number(it.turnover).toFixed(2) + "%";
  }

  function makeStockItemEl(it, mode) {
    const div = document.createElement("div");
    div.className = "stock-item";
    div.dataset.code = it.code;
    div.setAttribute("role", "button");
    div.tabIndex = 0;
    let meta;
    if (mode === "search") {
      meta = it.code + " · 点击加载足迹图";
    } else if (mode === "startup") {
      meta =
        it.code +
        " · 日期 " +
        (it.date || "-") +
        (it.warning_info ? " · " + it.warning_info : "");
    } else if (mode === "recent_spike") {
      meta =
        it.code +
        " · 近" +
        (it.recent_window_days != null ? it.recent_window_days : 7) +
        "日试盘 " +
        (it.spike_count != null ? it.spike_count : "?") +
        "次 · " +
        (it.date || "-") +
        turnoverLabel(it);
    } else {
      meta =
        it.code + " · 信号日 " + (it.date || "-") + turnoverLabel(it);
    }
    div.innerHTML =
      '<div class="stock-item-name">' +
      escapeHtml(it.name || it.code) +
      "</div>" +
      '<div class="stock-item-meta">' +
      escapeHtml(meta) +
      "</div>";
    div.addEventListener("click", function () {
      lastFpSource = mode === "search" ? "search" : poolSelect.value || "pullup";
      loadFootprint(it.code, it.name, lastFpSource);
    });
    div.addEventListener("keydown", function (ev) {
      if (ev.key === "Enter" || ev.key === " ") {
        ev.preventDefault();
        lastFpSource = mode === "search" ? "search" : poolSelect.value || "pullup";
        loadFootprint(it.code, it.name, lastFpSource);
      }
    });
    return div;
  }

  function refreshActiveHighlight() {
    document.querySelectorAll(".stock-item").forEach(function (el) {
      el.classList.toggle("active", el.dataset.code === activeCode);
    });
    renderFavoritesList();
  }

  function renderFavoritesList() {
    if (!Fav || !listFavorites) return;
    Fav.render(listFavorites, {
      getActiveCode: function () {
        return activeCode;
      },
      onSelect: function (entry) {
        lastFpSource = "favorite";
        lastFavoriteStrategyLabel =
          entry.strategyLabel || FP_SOURCE_LABELS.favorite;
        loadFootprint(entry.code, entry.name, "favorite");
      },
      onRemove: function () {
        refreshActiveHighlight();
      },
    });
  }

  function strategyLabelForNewFavorite() {
    if (lastFpSource === "favorite" && lastFavoriteStrategyLabel) {
      return lastFavoriteStrategyLabel;
    }
    return FP_SOURCE_LABELS[lastFpSource] || "买卖足迹";
  }

  function addCurrentToFavorites() {
    if (!activeCode) {
      setStatus("请先加载一只股票", true);
      return;
    }
    if (!Fav) {
      setStatus("收藏模块未加载", true);
      return;
    }
    const code = String(activeCode).trim();
    const name = activeName || code;
    const ok = Fav.add({
      code: code,
      name: name,
      strategyLabel: strategyLabelForNewFavorite(),
      addedAt: new Date().toISOString().slice(0, 10),
    });
    if (!ok) {
      setStatus("收藏保存失败（浏览器可能禁止本地存储）", true);
      return;
    }
    renderFavoritesList();
    setStatus("已加入收藏");
  }

  function renderList(container, items, mode) {
    container.innerHTML = "";
    if (!items.length) {
      const empty = document.createElement("div");
      empty.className = "list-empty";
      empty.textContent = "暂无数据";
      container.appendChild(empty);
      return;
    }
    items.forEach(function (it) {
      container.appendChild(makeStockItemEl(it, mode));
    });
    refreshActiveHighlight();
  }

  async function fetchStockPool() {
    poolState.loading = true;
    applyPagerUi(poolState, pagerPoolInfo, pagerPoolPrev, pagerPoolNext);
    const pool = poolSelect.value || "pullup";
    const params = new URLSearchParams({
      pool: pool,
      page: String(poolState.page),
      page_size: String(poolState.pageSize),
    });
    try {
      const res = await fetch("/api/footprint/stock-pool?" + params.toString());
      const json = await res.json();
      if (!json.ok) throw new Error(json.error || "加载失败");
      poolState.total = json.total || 0;
      renderList(listPool, json.items || [], pool);
    } catch (e) {
      renderList(listPool, [], pool);
      setStatus(String(e.message || e), true);
    } finally {
      poolState.loading = false;
      applyPagerUi(poolState, pagerPoolInfo, pagerPoolPrev, pagerPoolNext);
    }
  }

  async function fetchSearch() {
    searchState.loading = true;
    applyPagerUi(
      searchState,
      pagerSearchInfo,
      pagerSearchPrev,
      pagerSearchNext
    );
    const params = new URLSearchParams({
      pool: "search",
      q: searchState.query,
      page: String(searchState.page),
      page_size: String(searchState.pageSize),
    });
    try {
      const res = await fetch("/api/footprint/stock-pool?" + params.toString());
      const json = await res.json();
      if (!json.ok) throw new Error(json.error || "检索失败");
      searchState.total = json.total || 0;
      renderList(listSearch, json.items || [], "search");
    } catch (e) {
      renderList(listSearch, [], "search");
      setStatus(String(e.message || e), true);
    } finally {
      searchState.loading = false;
      applyPagerUi(
        searchState,
        pagerSearchInfo,
        pagerSearchPrev,
        pagerSearchNext
      );
    }
  }

  function showSearchPanel(show) {
    sidebarNormal.hidden = show;
    sidebarSearch.hidden = !show;
  }

  function updateHeader(payload) {
    const name = payload.name || activeName || payload.stock;
    fpStockTitle.textContent = payload.stock + " " + name;
    fpMeta.textContent =
      "近 " +
      payload.days.length +
      " 个交易日（" +
      payload.date_from +
      " ~ " +
      payload.date_to +
      "）· Delta/CVD=手数差 · 净流入=金额差(元)";
  }

  function setViewButtons() {
    btnViewDaily.classList.toggle("active", viewMode === "daily");
    btnViewIntraday.classList.toggle("active", viewMode === "intraday");
  }

  let progressTimers = [];
  let hideModalTimer = null;

  function clearProgressTimers() {
    progressTimers.forEach(clearTimeout);
    progressTimers = [];
    if (hideModalTimer) {
      clearTimeout(hideModalTimer);
      hideModalTimer = null;
    }
  }

  function setLoadModalStatus(text) {
    if (loadModalStatus) loadModalStatus.textContent = text;
  }

  function showLoadModal(stockCode, name) {
    if (!loadModal) return;
    clearProgressTimers();
    if (loadModalPanel) {
      loadModalPanel.classList.remove("is-error");
    }
    if (loadModalStock) {
      loadModalStock.textContent =
        stockCode + (name && name !== stockCode ? " · " + name : "");
    }
    if (loadProgressBar) {
      loadProgressBar.classList.remove("done");
    }
    setLoadModalStatus("正在连接通达信分笔服务…");
    loadModal.hidden = false;
    loadModal.setAttribute("aria-hidden", "false");
    document.body.classList.add("fp-modal-open");

    progressTimers.push(
      setTimeout(function () {
        setLoadModalStatus("正在拉取近 " + TRADING_DAYS + " 个交易日分笔…");
      }, 600)
    );
    progressTimers.push(
      setTimeout(function () {
        setLoadModalStatus("正在按价位聚合买卖足迹…");
      }, 2800)
    );
  }

  function hideLoadModal(delayMs) {
    clearProgressTimers();
    if (!loadModal) return;
    const hide = function () {
      loadModal.hidden = true;
      loadModal.setAttribute("aria-hidden", "true");
      document.body.classList.remove("fp-modal-open");
      if (loadModalPanel) loadModalPanel.classList.remove("is-error");
      if (loadProgressBar) loadProgressBar.classList.remove("done");
    };
    if (delayMs > 0) {
      hideModalTimer = setTimeout(function () {
        hideModalTimer = null;
        hide();
      }, delayMs);
    } else {
      hide();
    }
  }

  function showLoadModalError(message) {
    if (loadProgressBar) loadProgressBar.classList.add("done");
    if (loadModalPanel) loadModalPanel.classList.add("is-error");
    setLoadModalStatus(message || "加载失败");
    hideLoadModal(2200);
  }

  function showLoadModalSuccess() {
    if (loadProgressBar) loadProgressBar.classList.add("done");
    setLoadModalStatus("加载完成");
    hideLoadModal(350);
  }

  async function loadFootprint(code, name, source) {
    const stockCode = String(code || "").trim();
    if (!stockCode) return;
    if (source !== undefined && source !== null && source !== "") {
      lastFpSource = source;
      if (source !== "favorite") {
        lastFavoriteStrategyLabel = null;
      }
    }
    activeCode = stockCode;
    activeName = name || stockCode;
    refreshActiveHighlight();

    const token = ++loadToken;
    footprintRoot.hidden = true;
    showLoadModal(stockCode, activeName);
    setStatus("");

    const params = new URLSearchParams({
      days: String(TRADING_DAYS),
      name: activeName,
    });

    try {
      const res = await fetch(
        "/api/footprint/" + encodeURIComponent(stockCode) + "?" + params
      );
      const json = await res.json();
      if (token !== loadToken) return;
      if (!json.ok) throw new Error(json.error || "加载失败");
      const payload = json.data;
      if (token !== loadToken) return;
      showLoadModalSuccess();
      footprintRoot.hidden = false;
      updateHeader(payload);
      window.FootprintChart.setData(payload);
      window.FootprintChart.setViewMode(viewMode);
      setStatus("");
    } catch (e) {
      if (token !== loadToken) {
        hideLoadModal(0);
        return;
      }
      const msg = String(e.message || e);
      showLoadModalError(msg);
      footprintRoot.hidden = true;
      setStatus(msg, true);
    }
  }

  poolSelect.addEventListener("change", function () {
    poolState.page = 1;
    showSearchPanel(false);
    fetchStockPool();
  });

  pagerPoolPrev.addEventListener("click", function () {
    if (poolState.page > 1) {
      poolState.page--;
      fetchStockPool();
    }
  });
  pagerPoolNext.addEventListener("click", function () {
    poolState.page++;
    fetchStockPool();
  });
  pagerPoolSize.addEventListener("change", function () {
    poolState.pageSize = parseInt(pagerPoolSize.value, 10) || 10;
    poolState.page = 1;
    fetchStockPool();
  });

  pagerSearchPrev.addEventListener("click", function () {
    if (searchState.page > 1) {
      searchState.page--;
      fetchSearch();
    }
  });
  pagerSearchNext.addEventListener("click", function () {
    searchState.page++;
    fetchSearch();
  });
  pagerSearchSize.addEventListener("change", function () {
    searchState.pageSize = parseInt(pagerSearchSize.value, 10) || 10;
    searchState.page = 1;
    fetchSearch();
  });

  searchInput.addEventListener("input", function () {
    const q = searchInput.value.trim();
    clearTimeout(searchTimer);
    if (!q) {
      showSearchPanel(false);
      searchState.query = "";
      return;
    }
    searchTimer = setTimeout(function () {
      searchState.query = q;
      searchState.page = 1;
      showSearchPanel(true);
      document.getElementById("search-panel-title").textContent =
        '检索「' + q + '」';
      fetchSearch();
    }, 320);
  });

  btnManual.addEventListener("click", function () {
    const code = manualCode.value.trim();
    if (!code) {
      setStatus("请输入股票代码", true);
      return;
    }
    loadFootprint(code, null, "manual");
  });
  manualCode.addEventListener("keydown", function (ev) {
    if (ev.key === "Enter") btnManual.click();
  });

  btnViewDaily.addEventListener("click", function () {
    viewMode = "daily";
    setViewButtons();
    if (window.FootprintChart) window.FootprintChart.setViewMode("daily");
  });
  btnViewIntraday.addEventListener("click", function () {
    viewMode = "intraday";
    setViewButtons();
    if (window.FootprintChart) window.FootprintChart.setViewMode("intraday");
  });

  if (btnAddFavorite) {
    btnAddFavorite.addEventListener("click", function () {
      addCurrentToFavorites();
    });
  }

  if (Fav) {
    Fav.onChange(function () {
      renderFavoritesList();
    });
  }

  setViewButtons();
  renderFavoritesList();
  fetchStockPool();
})();
