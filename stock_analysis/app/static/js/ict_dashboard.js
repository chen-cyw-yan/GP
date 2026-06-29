(function () {
  const ICT_BARS = 150;
  const poolSelect = document.getElementById("stock-pool");
  const searchInput = document.getElementById("stock-search");
  const manualCode = document.getElementById("manual-code");
  const btnManual = document.getElementById("btn-load-manual");
  const sidebarNormal = document.getElementById("sidebar-normal");
  const sidebarSearch = document.getElementById("sidebar-search");
  const listPool = document.getElementById("list-pool");
  const listSearch = document.getElementById("list-search");
  const ictStockTitle = document.getElementById("ict-stock-title");
  const ictStatus = document.getElementById("ict-status");
  const ictSummary = document.getElementById("ict-summary");
  const listFavorites = document.getElementById("list-favorites");
  const btnAddFavorite = document.getElementById("btn-add-favorite");
  const chartHost = document.getElementById("chart-ict");

  const pagerPoolPrev = document.getElementById("pager-pool-prev");
  const pagerPoolNext = document.getElementById("pager-pool-next");
  const pagerPoolInfo = document.getElementById("pager-pool-info");
  const pagerPoolSize = document.getElementById("pager-pool-size");
  const pagerSearchPrev = document.getElementById("pager-search-prev");
  const pagerSearchNext = document.getElementById("pager-search-next");
  const pagerSearchInfo = document.getElementById("pager-search-info");
  const pagerSearchSize = document.getElementById("pager-search-size");

  const sumSh = document.getElementById("sum-sh");
  const sumSl = document.getElementById("sum-sl");
  const sumBos = document.getElementById("sum-bos");
  const sumChoch = document.getElementById("sum-choch");
  const sumFvgBull = document.getElementById("sum-fvg-bull");
  const sumFvgBear = document.getElementById("sum-fvg-bear");
  const sumObBull = document.getElementById("sum-ob-bull");
  const sumObBear = document.getElementById("sum-ob-bear");

  let activeCode = null;
  let activeName = null;
  let lastIctSource = "pullup";
  let lastFavoriteStrategyLabel = null;
  let searchTimer = null;
  let loadToken = 0;

  const Fav = window.DashboardFavorites;

  const ICT_SOURCE_LABELS = {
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
    ictStatus.textContent = msg || "";
    ictStatus.classList.toggle("error", !!isErr);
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
      meta = it.code + " · 点击加载 ICT 图";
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
      meta = it.code + " · 信号日 " + (it.date || "-") + turnoverLabel(it);
    }
    div.innerHTML =
      '<div class="stock-item-name">' +
      escapeHtml(it.name || it.code) +
      '</div><div class="meta">' +
      meta +
      "</div>";
    div.addEventListener("click", function () {
      lastIctSource = mode === "search" ? "search" : poolSelect.value || "pullup";
      loadIct(it.code, lastIctSource);
    });
    div.addEventListener("keydown", function (ev) {
      if (ev.key === "Enter" || ev.key === " ") {
        ev.preventDefault();
        lastIctSource = mode === "search" ? "search" : poolSelect.value || "pullup";
        loadIct(it.code, lastIctSource);
      }
    });
    return div;
  }

  function refreshActiveHighlight() {
    document.querySelectorAll(".stock-item").forEach(function (el) {
      el.classList.toggle(
        "active",
        !!activeCode && el.dataset.code === activeCode
      );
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
        lastIctSource = "favorite";
        lastFavoriteStrategyLabel =
          entry.strategyLabel || ICT_SOURCE_LABELS.favorite;
        loadIct(entry.code, "favorite");
      },
      onRemove: function () {
        refreshActiveHighlight();
      },
    });
  }

  function strategyLabelForNewFavorite() {
    if (lastIctSource === "favorite" && lastFavoriteStrategyLabel) {
      return lastFavoriteStrategyLabel;
    }
    return ICT_SOURCE_LABELS[lastIctSource] || "ICT分析";
  }

  function addCurrentToFavorites() {
    if (!activeCode) {
      setStatus("请先加载一只股票", true);
      return;
    }
    const code = String(activeCode).trim();
    const name = activeName || code;
    if (!Fav) {
      setStatus("收藏模块未加载", true);
      return;
    }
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

  function renderSummary(summary) {
    if (!summary || !ictSummary) return;
    ictSummary.hidden = false;
    sumSh.textContent = summary.swing_high != null ? summary.swing_high : "—";
    sumSl.textContent = summary.swing_low != null ? summary.swing_low : "—";
    sumBos.textContent = summary.bos_count != null ? summary.bos_count : "—";
    sumChoch.textContent =
      summary.choch_count != null ? summary.choch_count : "—";
    sumFvgBull.textContent =
      summary.fvg_bull != null ? summary.fvg_bull : "—";
    sumFvgBear.textContent =
      summary.fvg_bear != null ? summary.fvg_bear : "—";
    sumObBull.textContent = summary.ob_bull != null ? summary.ob_bull : "—";
    sumObBear.textContent = summary.ob_bear != null ? summary.ob_bear : "—";
  }

  function renderPlotly(plotlyJson) {
    if (!window.Plotly || !chartHost) {
      setStatus("Plotly 未加载", true);
      return;
    }
    let fig = plotlyJson;
    if (typeof fig === "string") {
      try {
        fig = JSON.parse(fig);
      } catch (e) {
        setStatus("图表数据解析失败", true);
        return;
      }
    }
    const data = fig.data || [];
    const layout = fig.layout || {};
    const config = {
      responsive: true,
      displayModeBar: true,
      scrollZoom: true,
    };
    Plotly.react(chartHost, data, layout, config);
  }

  async function parseJsonResponse(res) {
    const ct = (res.headers.get("content-type") || "").toLowerCase();
    if (!ct.includes("application/json")) {
      const text = await res.text();
      throw new Error(
        "服务器返回非 JSON（HTTP " +
          res.status +
          "），请重启服务后重试"
      );
    }
    return res.json();
  }

  async function loadIct(code, source) {
    if (!code) return;
    if (source !== undefined && source !== null && source !== "") {
      lastIctSource = source;
      if (source !== "favorite") {
        lastFavoriteStrategyLabel = null;
      }
    }
    const token = ++loadToken;
    activeCode = code;
    refreshActiveHighlight();
    setStatus("加载 ICT 分析…");
    if (ictSummary) ictSummary.hidden = true;

    try {
      const url =
        "/api/ict/" +
        encodeURIComponent(code) +
        "?bars=" +
        String(ICT_BARS);
      const res = await fetch(url);
      const json = await parseJsonResponse(res);
      if (token !== loadToken) return;

      if (!json.ok) {
        setStatus(json.error || "加载失败", true);
        return;
      }

      const d = json.data;
      activeName = String(d.name || "").trim() || code;
      ictStockTitle.textContent =
        activeName + " (" + d.code + ") · " + (d.bars || ICT_BARS) + " 根K线";
      renderSummary(d.summary);
      renderPlotly(d.plotly);
      setStatus(
        "最新收盘 " +
          (d.summary && d.summary.last_close != null
            ? d.summary.last_close
            : "—") +
          " · " +
          (d.summary && d.summary.last_date ? d.summary.last_date : "")
      );
    } catch (e) {
      if (token === loadToken) {
        setStatus("网络错误: " + e.message, true);
      }
    }
  }

  function renderEmptyHint(container, mode) {
    let hint =
      mode === "search"
        ? "未找到匹配股票"
        : mode === "startup"
          ? "暂无 need_to_analysis=1 的记录"
          : mode === "recent_spike"
            ? "近7个交易日内暂无出现2次及以上试盘日的标的"
            : "近期暂无试盘信号";
    container.innerHTML =
      '<div class="status-bar">' + escapeHtml(hint) + "</div>";
  }

  async function fetchPoolList() {
    if (poolState.loading) return;
    poolState.loading = true;
    poolState.pageSize = parseInt(pagerPoolSize.value, 10) || 10;
    applyPagerUi(
      poolState,
      pagerPoolInfo,
      pagerPoolPrev,
      pagerPoolNext
    );

    try {
      const params = new URLSearchParams({
        pool: poolSelect.value || "pullup",
        page: String(poolState.page),
        page_size: String(poolState.pageSize),
      });
      const res = await fetch("/api/ict/stock-pool?" + params.toString());
      const json = await parseJsonResponse(res);
      if (!json.ok) {
        poolState.total = 0;
        listPool.innerHTML =
          '<div class="status-bar error">' +
          escapeHtml(json.error || "列表加载失败") +
          "</div>";
        applyPagerUi(
          poolState,
          pagerPoolInfo,
          pagerPoolPrev,
          pagerPoolNext
        );
        return;
      }

      const items = json.items || [];
      poolState.total = json.total != null ? json.total : 0;
      const tp = totalPages(poolState.total, poolState.pageSize);
      if (poolState.page > tp) {
        poolState.page = Math.max(1, tp);
        poolState.loading = false;
        await fetchPoolList();
        return;
      }

      listPool.innerHTML = "";
      if (!items.length) {
        renderEmptyHint(listPool, poolSelect.value);
      } else {
        items.forEach(function (it) {
          listPool.appendChild(makeStockItemEl(it, poolSelect.value));
        });
        if (poolState.page === 1 && !activeCode) {
          loadIct(items[0].code);
        }
      }
      refreshActiveHighlight();
    } catch (e) {
      poolState.total = 0;
      listPool.innerHTML =
        '<div class="status-bar error">请求失败</div>';
    } finally {
      poolState.loading = false;
      applyPagerUi(
        poolState,
        pagerPoolInfo,
        pagerPoolPrev,
        pagerPoolNext
      );
    }
  }

  async function fetchSearchList() {
    const q = searchState.query;
    if (!q || q.length < 1) return;
    if (searchState.loading) return;
    searchState.loading = true;
    searchState.pageSize = parseInt(pagerSearchSize.value, 10) || 10;
    applyPagerUi(
      searchState,
      pagerSearchInfo,
      pagerSearchPrev,
      pagerSearchNext
    );

    try {
      const params = new URLSearchParams({
        pool: "search",
        q: q,
        page: String(searchState.page),
        page_size: String(searchState.pageSize),
      });
      const res = await fetch("/api/ict/stock-pool?" + params.toString());
      const json = await parseJsonResponse(res);
      if (!json.ok) {
        searchState.total = 0;
        listSearch.innerHTML =
          '<div class="status-bar error">' +
          escapeHtml(json.error || "检索失败") +
          "</div>";
        applyPagerUi(
          searchState,
          pagerSearchInfo,
          pagerSearchPrev,
          pagerSearchNext
        );
        return;
      }

      const items = json.items || [];
      searchState.total = json.total != null ? json.total : 0;
      const tp = totalPages(searchState.total, searchState.pageSize);
      if (searchState.page > tp) {
        searchState.page = Math.max(1, tp);
        searchState.loading = false;
        await fetchSearchList();
        return;
      }

      listSearch.innerHTML = "";
      if (!items.length) {
        renderEmptyHint(listSearch, "search");
      } else {
        items.forEach(function (it) {
          listSearch.appendChild(makeStockItemEl(it, "search"));
        });
      }
      refreshActiveHighlight();
    } catch (e) {
      searchState.total = 0;
      listSearch.innerHTML =
        '<div class="status-bar error">请求失败</div>';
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

  async function enterSearchMode(q) {
    sidebarNormal.setAttribute("hidden", "");
    sidebarSearch.removeAttribute("hidden");
    searchState.query = q;
    searchState.page = 1;
    listSearch.innerHTML = "";
    await fetchSearchList();
  }

  async function leaveSearchMode() {
    sidebarSearch.setAttribute("hidden", "");
    sidebarNormal.removeAttribute("hidden");
    poolState.page = 1;
    listPool.innerHTML = "";
    await fetchPoolList();
  }

  async function onSearchInputChanged() {
    const q = searchInput.value.trim();
    if (q.length >= 1) {
      searchState.query = q;
      searchState.page = 1;
      await enterSearchMode(q);
    } else {
      await leaveSearchMode();
    }
  }

  poolSelect.addEventListener("change", function () {
    poolState.page = 1;
    fetchPoolList();
  });

  pagerPoolPrev.addEventListener("click", function () {
    if (poolState.page > 1) {
      poolState.page -= 1;
      fetchPoolList();
    }
  });
  pagerPoolNext.addEventListener("click", function () {
    const tp = totalPages(poolState.total, poolState.pageSize);
    if (poolState.page < tp) {
      poolState.page += 1;
      fetchPoolList();
    }
  });
  pagerPoolSize.addEventListener("change", function () {
    poolState.pageSize = parseInt(pagerPoolSize.value, 10) || 10;
    poolState.page = 1;
    fetchPoolList();
  });

  pagerSearchPrev.addEventListener("click", function () {
    if (searchState.page > 1) {
      searchState.page -= 1;
      fetchSearchList();
    }
  });
  pagerSearchNext.addEventListener("click", function () {
    const tp = totalPages(searchState.total, searchState.pageSize);
    if (searchState.page < tp) {
      searchState.page += 1;
      fetchSearchList();
    }
  });
  pagerSearchSize.addEventListener("change", function () {
    searchState.pageSize = parseInt(pagerSearchSize.value, 10) || 10;
    searchState.page = 1;
    fetchSearchList();
  });

  searchInput.addEventListener("input", function () {
    clearTimeout(searchTimer);
    searchTimer = setTimeout(onSearchInputChanged, 320);
  });

  btnManual.addEventListener("click", function () {
    const c = (manualCode.value || "").trim();
    if (c) loadIct(c, "manual");
  });
  manualCode.addEventListener("keydown", function (ev) {
    if (ev.key === "Enter") {
      const c = (manualCode.value || "").trim();
      if (c) loadIct(c, "manual");
    }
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

  window.addEventListener("resize", function () {
    if (window.Plotly && chartHost) {
      Plotly.Plots.resize(chartHost);
    }
  });

  renderFavoritesList();
  fetchPoolList();
})();
