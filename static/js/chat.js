/* Chat frontend: polls hot messages every 2 s, pages history backwards on demand, sends
   messages and keeps presence alive with a heartbeat. All state is merged client-side by
   message id, so polling never duplicates or reorders bubbles. */
(function () {
  "use strict";

  var app = document.getElementById("app");
  if (!app) return;

  var nickname = app.dataset.nickname;
  var hotPageSize = parseInt(app.dataset.hotPageSize, 10) || 20;
  var historyPageSize = parseInt(app.dataset.historyPageSize, 10) || 20;
  var maxLen = parseInt(app.dataset.maxContentLen, 10) || 500;

  var messagesEl = document.getElementById("messages");
  var listEl = document.getElementById("message-list");
  var inputEl = document.getElementById("input");
  var counterEl = document.getElementById("counter");
  var sendBtn = document.getElementById("send");
  var errorEl = document.getElementById("send-error");
  var historyBtn = document.getElementById("load-history");
  var historyTip = document.getElementById("history-tip");
  var onlineListEl = document.getElementById("online-list");
  var onlineCountEl = document.getElementById("online-count");
  var connStateEl = document.getElementById("conn-state");
  var degradedEl = document.getElementById("degraded-banner");

  // Client-side cache keyed by message id (the idempotency key). Polling and history pages
  // overlap, so this map is the single source of truth for dedupe and ordering.
  var messagesById = new Map();
  var oldestDbId = null;
  var hasMoreHistory = true;
  var historyLoading = false;
  var firstLoad = true;

  // ---------------- Basic helpers ----------------

  function escapeId(id) {
    return String(id).replace(/"/g, "");
  }

  // Fetch wrapper: attaches JSON headers, redirects on 401, and throws an Error carrying
  // the HTTP status and parsed body so callers can branch on 409/429.
  async function api(url, options) {
    var opts = options || {};
    opts.headers = Object.assign({ "Content-Type": "application/json" }, opts.headers || {});
    var res = await fetch(url, opts);
    if (res.status === 401) {
      window.location.href = "/login";
      throw new Error("未登录");
    }
    var data = {};
    try { data = await res.json(); } catch (e) { data = {}; }
    if (!res.ok) {
      var err = new Error(data.error || ("请求失败 (" + res.status + ")"));
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function formatTime(ms) {
    var date = new Date(ms);
    var now = new Date();
    var hh = String(date.getHours()).padStart(2, "0");
    var mm = String(date.getMinutes()).padStart(2, "0");
    var ss = String(date.getSeconds()).padStart(2, "0");
    var sameDay =
      date.getFullYear() === now.getFullYear() &&
      date.getMonth() === now.getMonth() &&
      date.getDate() === now.getDate();
    if (sameDay) return hh + ":" + mm + ":" + ss;
    return (
      String(date.getMonth() + 1).padStart(2, "0") + "-" +
      String(date.getDate()).padStart(2, "0") + " " + hh + ":" + mm
    );
  }

  function isNearBottom() {
    return messagesEl.scrollHeight - messagesEl.scrollTop - messagesEl.clientHeight < 90;
  }

  function scrollToBottom() {
    messagesEl.scrollTop = messagesEl.scrollHeight;
  }

  function setBanner(degraded) {
    if (!degradedEl) return;
    degradedEl.hidden = !degraded;
  }

  function setConnState(ok) {
    connStateEl.textContent = ok ? "实时同步中" : "连接中断，正在重试…";
    connStateEl.style.color = ok ? "var(--accent)" : "var(--danger)";
  }

  // ---------------- Rendering ----------------

  // Merge by id: keep the newest copy, but never drop a db_id learned from the MySQL
  // history page, because that id is the cursor for the next older page.
  function mergeMessages(messages) {
    messages.forEach(function (msg) {
      var existing = messagesById.get(msg.id);
      if (existing) {
        // Keep the db_id obtained from the MySQL history page to avoid losing the paging cursor
        if (!existing.db_id && msg.db_id) existing.db_id = msg.db_id;
      } else {
        messagesById.set(msg.id, msg);
      }
    });
  }

  // The smallest known MySQL id is the cursor for "load earlier"; null until at least one
  // message has been archived and fetched from MySQL.
  function updateOldestDbId() {
    var min = null;
    messagesById.forEach(function (msg) {
      if (msg.db_id != null && (min === null || msg.db_id < min)) min = msg.db_id;
    });
    oldestDbId = min;
  }

  // Stable order: sent_at first, then db_id, so messages sent in the same millisecond do
  // not jump around between polls.
  function sortedMessages() {
    return Array.from(messagesById.values()).sort(function (a, b) {
      if (a.sent_at !== b.sent_at) return a.sent_at - b.sent_at;
      return (a.db_id || 0) - (b.db_id || 0);
    });
  }

  // Anchor message currently at the top of the viewport, used to keep the scroll position
  // stable when history is prepended or a poll re-renders the list.
  function firstVisibleMessageId() {
    var nodes = listEl.querySelectorAll(".msg[data-id]");
    var top = messagesEl.getBoundingClientRect().top;
    for (var i = 0; i < nodes.length; i += 1) {
      if (nodes[i].getBoundingClientRect().bottom > top + 4) {
        return nodes[i].getAttribute("data-id");
      }
    }
    return null;
  }

  function render() {
    var list = sortedMessages();
    listEl.innerHTML = "";

    if (list.length === 0) {
      var empty = document.createElement("div");
      empty.className = "empty";
      empty.textContent = "还没有消息，说点什么吧。";
      listEl.appendChild(empty);
      return;
    }

    list.forEach(function (msg) {
      var wrap = document.createElement("div");
      wrap.className = "msg" + (msg.nickname === nickname ? " own" : "");
      wrap.setAttribute("data-id", escapeId(msg.id));

      var bubbleWrap = document.createElement("div");
      bubbleWrap.className = "bubble-wrap";

      var meta = document.createElement("div");
      meta.className = "meta";
      var nameEl = document.createElement("strong");
      nameEl.textContent = msg.nickname === nickname ? msg.nickname + "（我）" : msg.nickname;
      var timeEl = document.createElement("span");
      timeEl.textContent = formatTime(msg.sent_at);
      meta.appendChild(nameEl);
      meta.appendChild(timeEl);

      var bubble = document.createElement("div");
      bubble.className = "bubble";
      bubble.textContent = msg.content;

      bubbleWrap.appendChild(meta);
      bubbleWrap.appendChild(bubble);
      wrap.appendChild(bubbleWrap);
      listEl.appendChild(wrap);
    });
  }

  function renderOnline(users, count) {
    onlineListEl.innerHTML = "";
    (users || []).forEach(function (name) {
      var li = document.createElement("li");
      li.textContent = name;
      if (name === nickname) li.className = "self";
      onlineListEl.appendChild(li);
    });
    onlineCountEl.textContent = String(count != null ? count : (users || []).length);
  }

  // ---------------- Data loading ----------------

  // Poll the hot endpoint. Scroll to the bottom only on first load, a forced refresh (own
  // send) or when the user is already near it; otherwise keep the visible message in place.
  async function loadHot(forceScroll) {
    var shouldScroll = forceScroll || firstLoad || isNearBottom();
    var keepId = firstLoad ? null : firstVisibleMessageId();
    try {
      var data = await api("/api/messages/hot?limit=" + hotPageSize);
      mergeMessages(data.messages || []);
      updateOldestDbId();
      render();
      if (shouldScroll) {
        scrollToBottom();
      } else if (keepId) {
        var node = listEl.querySelector('.msg[data-id="' + keepId + '"]');
        if (node) node.scrollIntoView({ block: "start" });
      }
      renderOnline(data.online_users, data.online_count);
      setBanner(data.degraded);
      setConnState(true);
      firstLoad = false;
    } catch (e) {
      if (e.status !== 401) setConnState(false);
    }
  }

  // Load one older page using before_id when known, else before_key (a message still being
  // archived answers 409). The scroll anchor and old height are restored after re-render.
  async function loadHistory() {
    if (historyLoading || !hasMoreHistory) return;
    historyLoading = true;
    historyBtn.disabled = true;
    historyTip.textContent = "加载中…";
    var anchor = firstVisibleMessageId();
    var oldHeight = messagesEl.scrollHeight;

    var url = "/api/messages/history?limit=" + historyPageSize;
    if (oldestDbId != null) {
      url += "&before_id=" + oldestDbId;
    } else {
      var oldest = sortedMessages()[0];
      if (!oldest) {
        historyLoading = false;
        historyBtn.disabled = false;
        historyTip.textContent = "";
        return;
      }
      url += "&before_key=" + encodeURIComponent(oldest.id);
    }

    try {
      var data = await api(url);
      mergeMessages(data.messages || []);
      updateOldestDbId();
      hasMoreHistory = !!data.has_more;
      render();
      messageScrollPreserve(anchor, oldHeight);
      if (!hasMoreHistory) {
        historyBtn.disabled = true;
        historyBtn.textContent = "已到最早";
        historyTip.textContent = "已经是最早的消息了";
      } else {
        historyBtn.disabled = false;
        historyTip.textContent = "已加载 " + (data.messages || []).length + " 条更早消息";
      }
    } catch (e) {
      if (e.status === 409) {
        historyTip.textContent = "最新消息仍在归档中，请稍后再试";
      } else {
        historyTip.textContent = e.message;
      }
      historyBtn.disabled = false;
    } finally {
      historyLoading = false;
    }
  }

  // Keep the anchor at the top of the scroll area; fall back to preserving the scroll
  // height when the anchor message is no longer present.
  function messageScrollPreserve(anchor, oldHeight) {
    if (anchor) {
      var node = listEl.querySelector('.msg[data-id="' + anchor + '"]');
      if (node) {
        node.scrollIntoView({ block: "start" });
        return;
      }
    }
    messagesEl.scrollTop = messagesEl.scrollHeight - oldHeight;
  }

  // ---------------- Sending and heartbeat ----------------

  function updateCounter() {
    counterEl.textContent = inputEl.value.length + "/" + maxLen;
  }

  function clearError() {
    errorEl.textContent = "";
  }

  // Send once, then force a hot refresh so the new bubble appears even if polling lags.
  // A 429 surfaces the server's remaining seconds instead of a generic error.
  async function sendMessage() {
    var content = inputEl.value.trim();
    if (!content) return;
    sendBtn.disabled = true;
    clearError();
    try {
      await api("/api/messages", {
        method: "POST",
        body: JSON.stringify({ content: content })
      });
      inputEl.value = "";
      updateCounter();
      await loadHot(true);
    } catch (e) {
      if (e.status === 429) {
        var seconds = (e.data && e.data.remaining_seconds) || 120;
        errorEl.textContent = "内容重复，请 " + seconds + " 秒后再发送相同内容";
      } else if (e.status === 401) {
        return;
      } else {
        errorEl.textContent = e.message;
      }
    } finally {
      sendBtn.disabled = false;
      inputEl.focus();
    }
  }

  async function heartbeat() {
    try {
      await api("/api/heartbeat", { method: "POST" });
    } catch (e) {
      /* Heartbeat failures recover on the next round; do not interrupt the user */
    }
  }

  // ---------------- Event binding ----------------

  historyBtn.addEventListener("click", loadHistory);
  sendBtn.addEventListener("click", sendMessage);

  inputEl.addEventListener("input", updateCounter);

  inputEl.addEventListener("keydown", function (event) {
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      sendMessage();
    }
  });

  updateCounter();
  loadHot(true);
  heartbeat();
  // Polling is intentionally simple (2 s); the heartbeat is slower (60 s) because the
  // presence timeout is much longer, so one missed beat does not drop the user.
  setInterval(function () { loadHot(false); }, 2000);
  setInterval(heartbeat, 60000);
})();