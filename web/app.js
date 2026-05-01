const feed = document.getElementById("feed");
const statusDot = document.getElementById("statusDot");
const statusText = document.getElementById("statusText");
const subText = document.getElementById("subText");
const countText = document.getElementById("countText");
const tickerInput = document.getElementById("tickerInput");
const subForm = document.getElementById("subForm");
const firehoseBtn = document.getElementById("firehoseBtn");
const pauseBtn = document.getElementById("pauseBtn");
const clearBtn = document.getElementById("clearBtn");
const pendingBtn = document.getElementById("pendingBtn");

let ws = null;
let paused = false;
let hovering = false;
let pending = [];
let articles = new Map();
let reconnectTimer = null;

function connect() {
  clearTimeout(reconnectTimer);
  const protocol = location.protocol === "https:" ? "wss" : "ws";
  ws = new WebSocket(`${protocol}://${location.host}/ws`);

  ws.addEventListener("open", () => {
    setStatus({ connected: true, message: "browser connected" });
  });

  ws.addEventListener("message", event => {
    const msg = JSON.parse(event.data);
    if (msg.type === "status") setStatus(msg.status);
    if (msg.type === "snapshot") renderSnapshot(msg.articles || []);
    if (msg.type === "article" && msg.article) receiveArticle(msg.article);
    if (msg.type === "error") setStatus({ connected: false, message: msg.error });
  });

  ws.addEventListener("close", () => {
    setStatus({ connected: false, message: "browser reconnecting" });
    reconnectTimer = setTimeout(connect, 1500);
  });
}

function setStatus(status) {
  const connected = Boolean(status.connected);
  statusDot.className = connected ? "dot ok" : "dot";
  statusText.textContent = status.message || (connected ? "connected" : "disconnected");
  if (status.subscription) {
    subText.textContent = status.subscription.includes("*") ? "firehose" : status.subscription.join(", ");
    tickerInput.value = status.subscription.includes("*") ? "" : status.subscription.join(", ");
  }
  if (typeof status.article_count === "number") updateCount(status.article_count);
}

function renderSnapshot(items) {
  articles.clear();
  feed.replaceChildren();
  items.forEach(article => {
    const normalized = normalizeArticle(article);
    articles.set(normalized.id, normalized);
    feed.appendChild(articleNode(normalized));
  });
  updateCount(articles.size);
}

function receiveArticle(article) {
  if (paused || hovering) {
    pending.unshift(normalizeArticle(article));
    updatePending();
    return;
  }
  addArticle(article);
}

function addArticle(article) {
  const normalized = normalizeArticle(article);
  if (!normalized.id || articles.has(normalized.id)) return;
  articles.set(normalized.id, normalized);
  feed.prepend(articleNode(normalized));
  trimFeed();
  updateCount(articles.size);
}

function flushPending() {
  const waiting = pending.splice(0, pending.length).reverse();
  waiting.forEach(addArticle);
  updatePending();
}

function updatePending() {
  pendingBtn.hidden = pending.length === 0;
  pendingBtn.textContent = `${pending.length} waiting`;
}

function trimFeed() {
  while (feed.children.length > 500) {
    const node = feed.lastElementChild;
    if (!node) break;
    articles.delete(node.dataset.id);
    node.remove();
  }
}

function updateCount(count) {
  countText.textContent = `${count} item${count === 1 ? "" : "s"}`;
}

function normalizeArticle(article) {
  return {
    id: article.id || crypto.randomUUID(),
    ticker: clean(article.ticker),
    exchange: clean(article.exchange),
    tickers: Array.isArray(article.tickers) ? article.tickers : [],
    title: clean(article.title) || "(untitled)",
    author: clean(article.author),
    created: clean(article.created),
    body: clean(article.article_body),
    url: clean(article.url),
    latency: Number(article.latency_ms || 0),
  };
}

function articleNode(article) {
  const node = document.createElement("article");
  node.className = "newsItem";
  node.dataset.id = article.id;
  node.tabIndex = 0;
  node.role = "link";
  node.addEventListener("click", () => openArticle(article));
  node.addEventListener("keydown", event => {
    if (event.key === "Enter") openArticle(article);
  });

  const tickers = article.tickers.length ? article.tickers : (article.ticker ? [article.ticker] : []);
  const tags = tickers.slice(0, 6).map(t => `<span class="ticker">${escapeHTML(t)}</span>`).join("");
  const riskTags = classify(article).map(t => `<span class="tag">${escapeHTML(t)}</span>`).join("");
  const time = article.created ? formatTime(article.created) : "time unknown";
  const latency = article.latency > 0 ? `<span>${article.latency} ms</span>` : "";
  const source = article.author ? `<span>${escapeHTML(article.author)}</span>` : "";
  const exchange = article.exchange ? `<span>${escapeHTML(article.exchange)}</span>` : "";
  const preview = article.body ? `<p>${escapeHTML(article.body).slice(0, 320)}</p>` : "";

  node.innerHTML = `
    <div class="itemTop">
      <div class="tickerRow">${tags || '<span class="ticker empty">NEWS</span>'}</div>
      <time>${escapeHTML(time)}</time>
    </div>
    <h2>${escapeHTML(article.title)}</h2>
    <div class="meta">${source}${exchange}${latency}${riskTags}</div>
    ${preview}
  `;
  return node;
}

function openArticle(article) {
  const target = article.url || `/article/${encodeURIComponent(article.id)}`;
  window.open(target, "_blank", "noopener,noreferrer");
}

function classify(article) {
  const text = `${article.title} ${article.body}`.toLowerCase();
  const tags = [];
  if (/\boffering|registered direct|atm\b/.test(text)) tags.push("financing");
  if (/\bfda|phase [123]|clinical|trial|approval\b/.test(text)) tags.push("clinical");
  if (/\bmerger|acquisition|buyout|strategic alternatives\b/.test(text)) tags.push("m&a");
  if (/\bearnings|revenue|guidance|results\b/.test(text)) tags.push("earnings");
  if (/\bcontract|partnership|agreement|order\b/.test(text)) tags.push("deal");
  return tags.slice(0, 3);
}

function subscribeFromInput() {
  const raw = tickerInput.value.trim();
  const tickers = raw === "" || raw === "*" ? ["*"] : raw.split(/[,\s;]+/).filter(Boolean);
  ws?.send(JSON.stringify({ action: "subscribe", tickers }));
}

subForm.addEventListener("submit", event => {
  event.preventDefault();
  subscribeFromInput();
});

firehoseBtn.addEventListener("click", () => {
  tickerInput.value = "";
  ws?.send(JSON.stringify({ action: "firehose" }));
});

pauseBtn.addEventListener("click", () => {
  paused = !paused;
  pauseBtn.textContent = paused ? "Resume" : "Pause";
  pauseBtn.classList.toggle("active", paused);
  if (!paused && !hovering) flushPending();
});

clearBtn.addEventListener("click", () => {
  articles.clear();
  pending = [];
  feed.replaceChildren();
  updatePending();
  updateCount(0);
});

pendingBtn.addEventListener("click", flushPending);
feed.addEventListener("mouseenter", () => { hovering = true; });
feed.addEventListener("mouseleave", () => {
  hovering = false;
  if (!paused) flushPending();
});

function formatTime(raw) {
  const date = new Date(raw);
  if (Number.isNaN(date.getTime())) return raw;
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function clean(value) {
  return String(value || "").trim();
}

function escapeHTML(value) {
  return String(value).replace(/[&<>"']/g, char => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  }[char]));
}

connect();
