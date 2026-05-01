package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"
)

type Config struct {
	ServerPort int    `yaml:"server_port"`
	Timezone   string `yaml:"timezone"`
	RTPR       struct {
		APIBase             string   `yaml:"api_base"`
		WebSocketURL        string   `yaml:"websocket_url"`
		DefaultTickers      []string `yaml:"default_tickers"`
		InitialLimit        int      `yaml:"initial_limit"`
		MaxArticles         int      `yaml:"max_articles"`
		ReconnectMinSeconds int      `yaml:"reconnect_min_seconds"`
		ReconnectMaxSeconds int      `yaml:"reconnect_max_seconds"`
	} `yaml:"rtpr"`
	Logging struct {
		Level string `yaml:"level"`
	} `yaml:"logging"`
}

type Article struct {
	ID             string    `json:"id"`
	Ticker         string    `json:"ticker"`
	Exchange       string    `json:"exchange"`
	Tickers        []string  `json:"tickers"`
	Title          string    `json:"title"`
	Author         string    `json:"author"`
	Created        string    `json:"created"`
	ArticleBody    string    `json:"article_body"`
	URL            string    `json:"url"`
	ReceivedAt     time.Time `json:"received_at"`
	RTPRTimestamp  string    `json:"rtpr_timestamp,omitempty"`
	ServerSentAtMS int64     `json:"server_sent_at_ms,omitempty"`
	LatencyMS      int64     `json:"latency_ms,omitempty"`
}

func (a *Article) UnmarshalJSON(data []byte) error {
	type articleNoMethods Article
	var raw struct {
		articleNoMethods
		URL         string `json:"url"`
		Link        string `json:"link"`
		ArticleURL  string `json:"article_url"`
		SourceURL   string `json:"source_url"`
		Canonical   string `json:"canonical_url"`
		CreatedAt   string `json:"created_at"`
		PublishedAt string `json:"published_at"`
		Body        string `json:"body"`
		Summary     string `json:"summary"`
		Symbols     any    `json:"symbols"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*a = Article(raw.articleNoMethods)
	if a.URL == "" {
		a.URL = firstNonBlank(raw.URL, raw.Link, raw.ArticleURL, raw.SourceURL, raw.Canonical)
	}
	if a.Created == "" {
		a.Created = firstNonBlank(raw.CreatedAt, raw.PublishedAt)
	}
	if a.ArticleBody == "" {
		a.ArticleBody = firstNonBlank(raw.Body, raw.Summary)
	}
	a.Ticker = strings.ToUpper(strings.TrimSpace(a.Ticker))
	a.Exchange = strings.ToUpper(strings.TrimSpace(a.Exchange))
	a.Tickers = normalizeTickers(append(a.Tickers, tickersFromAny(raw.Symbols)...))
	if a.Ticker != "" {
		a.Tickers = normalizeTickers(append([]string{a.Ticker}, a.Tickers...))
	}
	a.ID = articleID(*a)
	return nil
}

type Status struct {
	Connected       bool      `json:"connected"`
	Authenticated   bool      `json:"authenticated"`
	Subscription    []string  `json:"subscription"`
	Message         string    `json:"message"`
	LastError       string    `json:"last_error,omitempty"`
	ArticleCount    int       `json:"article_count"`
	LastConnectedAt time.Time `json:"last_connected_at,omitempty"`
}

type Envelope struct {
	Type     string    `json:"type"`
	Status   Status    `json:"status,omitempty"`
	Article  *Article  `json:"article,omitempty"`
	Articles []Article `json:"articles,omitempty"`
	Message  string    `json:"message,omitempty"`
	Error    string    `json:"error,omitempty"`
}

type Hub struct {
	mu           sync.RWMutex
	clients      map[*Client]bool
	articles     []Article
	articleByID  map[string]Article
	subscription []string
	status       Status
	maxArticles  int
	onSubscribe  func([]string)
}

func NewHub(maxArticles int, defaultSub []string) *Hub {
	sub := normalizeSubscription(defaultSub)
	return &Hub{
		clients:      make(map[*Client]bool),
		articleByID:  make(map[string]Article),
		subscription: sub,
		maxArticles:  maxArticles,
		status: Status{
			Subscription: sub,
			Message:      "starting",
		},
	}
}

func (h *Hub) Register(c *Client) {
	h.mu.Lock()
	h.clients[c] = true
	status := h.statusLocked()
	recent := append([]Article(nil), h.articles...)
	h.mu.Unlock()

	c.send <- Envelope{Type: "status", Status: status}
	if len(recent) > 0 {
		c.send <- Envelope{Type: "snapshot", Articles: recent}
	}
}

func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	if h.clients[c] {
		delete(h.clients, c)
		close(c.send)
	}
	h.mu.Unlock()
}

func (h *Hub) AddArticles(articles []Article) {
	if len(articles) == 0 {
		return
	}
	added := make([]Article, 0, len(articles))
	h.mu.Lock()
	for _, article := range articles {
		article = normalizeArticle(article)
		if article.ID == "" || article.Title == "" {
			continue
		}
		if _, exists := h.articleByID[article.ID]; exists {
			continue
		}
		h.articleByID[article.ID] = article
		h.articles = append(h.articles, article)
		added = append(added, article)
	}
	sortArticles(h.articles)
	if len(h.articles) > h.maxArticles {
		for _, old := range h.articles[h.maxArticles:] {
			delete(h.articleByID, old.ID)
		}
		h.articles = h.articles[:h.maxArticles]
	}
	h.status.ArticleCount = len(h.articles)
	h.mu.Unlock()

	sortArticles(added)
	for i := len(added) - 1; i >= 0; i-- {
		article := added[i]
		h.Broadcast(Envelope{Type: "article", Article: &article})
	}
	h.Broadcast(Envelope{Type: "status", Status: h.GetStatus()})
}

func (h *Hub) GetArticle(id string) (Article, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	a, ok := h.articleByID[id]
	return a, ok
}

func (h *Hub) Recent() []Article {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return append([]Article(nil), h.articles...)
}

func (h *Hub) SetStatus(mut func(*Status)) {
	h.mu.Lock()
	mut(&h.status)
	h.status.Subscription = append([]string(nil), h.subscription...)
	status := h.statusLocked()
	h.mu.Unlock()
	h.Broadcast(Envelope{Type: "status", Status: status})
}

func (h *Hub) GetStatus() Status {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.statusLocked()
}

func (h *Hub) SetSubscription(tickers []string) {
	sub := normalizeSubscription(tickers)
	h.mu.Lock()
	h.subscription = sub
	h.status.Subscription = append([]string(nil), sub...)
	status := h.statusLocked()
	cb := h.onSubscribe
	h.mu.Unlock()

	h.Broadcast(Envelope{Type: "status", Status: status})
	if cb != nil {
		cb(sub)
	}
}

func (h *Hub) Subscription() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return append([]string(nil), h.subscription...)
}

func (h *Hub) Broadcast(env Envelope) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.clients {
		select {
		case c.send <- env:
		default:
			go c.Close()
		}
	}
}

func (h *Hub) statusLocked() Status {
	s := h.status
	s.Subscription = append([]string(nil), h.subscription...)
	s.ArticleCount = len(h.articles)
	return s
}

type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan Envelope
}

func (c *Client) Close() {
	_ = c.conn.Close()
	c.hub.Unregister(c)
}

func (c *Client) readPump() {
	defer c.Close()
	c.conn.SetReadLimit(8192)
	for {
		var msg struct {
			Action  string   `json:"action"`
			Tickers []string `json:"tickers"`
			Query   string   `json:"query"`
		}
		if err := c.conn.ReadJSON(&msg); err != nil {
			return
		}
		switch strings.ToLower(strings.TrimSpace(msg.Action)) {
		case "subscribe":
			tickers := msg.Tickers
			if len(tickers) == 0 {
				tickers = parseTickerList(msg.Query)
			}
			c.hub.SetSubscription(tickers)
		case "firehose":
			c.hub.SetSubscription([]string{"*"})
		}
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(25 * time.Second)
	defer func() {
		ticker.Stop()
		c.Close()
	}()
	for {
		select {
		case env, ok := <-c.send:
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteJSON(env); err != nil {
				return
			}
		case <-ticker.C:
			if err := c.conn.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(5*time.Second)); err != nil {
				return
			}
		}
	}
}

type Upstream struct {
	cfg         Config
	apiKey      string
	hub         *Hub
	httpClient  *http.Client
	subscribeCh chan []string
}

type lockedConn struct {
	*websocket.Conn
	mu sync.Mutex
}

func (c *lockedConn) WriteJSONLocked(v any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.WriteJSON(v)
}

func NewUpstream(cfg Config, apiKey string, hub *Hub) *Upstream {
	return &Upstream{
		cfg:         cfg,
		apiKey:      strings.TrimSpace(apiKey),
		hub:         hub,
		httpClient:  &http.Client{Timeout: 12 * time.Second},
		subscribeCh: make(chan []string, 8),
	}
}

func (u *Upstream) SetSubscription(tickers []string) {
	sub := normalizeSubscription(tickers)
	select {
	case u.subscribeCh <- sub:
	default:
		go func() { u.subscribeCh <- sub }()
	}
	go u.fetchRecent(sub)
}

func (u *Upstream) Run(ctx context.Context) {
	if u.apiKey == "" {
		u.hub.SetStatus(func(s *Status) {
			s.Authenticated = false
			s.Connected = false
			s.Message = "set RTPR_API_KEY in .env to connect"
		})
		<-ctx.Done()
		return
	}
	u.hub.SetStatus(func(s *Status) {
		s.Authenticated = true
		s.Message = "connecting"
	})
	go u.fetchRecent(u.hub.Subscription())

	backoff := time.Duration(maxInt(u.cfg.RTPR.ReconnectMinSeconds, 1)) * time.Second
	maxBackoff := time.Duration(maxInt(u.cfg.RTPR.ReconnectMaxSeconds, 30)) * time.Second

	for ctx.Err() == nil {
		err := u.connectOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		u.hub.SetStatus(func(s *Status) {
			s.Connected = false
			if err != nil {
				s.LastError = err.Error()
				s.Message = "reconnecting"
			}
		})
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (u *Upstream) connectOnce(ctx context.Context) error {
	wsURL, err := withAPIKey(u.cfg.RTPR.WebSocketURL, u.apiKey)
	if err != nil {
		return err
	}
	rawConn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return err
	}
	conn := &lockedConn{Conn: rawConn}
	defer conn.Close()

	u.hub.SetStatus(func(s *Status) {
		s.Connected = true
		s.LastConnectedAt = time.Now()
		s.LastError = ""
		s.Message = "connected"
	})

	desired := u.hub.Subscription()
	readErr := make(chan error, 1)
	go func() {
		readErr <- u.readLoop(conn)
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-readErr:
			return err
		case sub := <-u.subscribeCh:
			desired = normalizeSubscription(sub)
			if err := sendSubscription(conn, desired); err != nil {
				return err
			}
		default:
			_ = desired
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (u *Upstream) readLoop(conn *lockedConn) error {
	for {
		var msg struct {
			Type           string          `json:"type"`
			Message        string          `json:"message"`
			Code           string          `json:"code"`
			Timestamp      string          `json:"timestamp"`
			Tickers        []string        `json:"tickers"`
			Data           json.RawMessage `json:"data"`
			ServerSentAtMS int64           `json:"server_sent_at_ms"`
		}
		if err := conn.ReadJSON(&msg); err != nil {
			return err
		}
		switch strings.ToLower(msg.Type) {
		case "connected":
			if err := sendSubscription(conn, u.hub.Subscription()); err != nil {
				return err
			}
			u.hub.SetStatus(func(s *Status) {
				s.Message = firstNonBlank(msg.Message, "connected")
			})
		case "subscribed":
			u.hub.SetStatus(func(s *Status) {
				s.Message = firstNonBlank(msg.Message, "subscribed")
			})
		case "article":
			var article Article
			if err := json.Unmarshal(msg.Data, &article); err != nil {
				u.hub.Broadcast(Envelope{Type: "error", Error: "decode article: " + err.Error()})
				continue
			}
			article.RTPRTimestamp = msg.Timestamp
			article.ServerSentAtMS = msg.ServerSentAtMS
			u.hub.AddArticles([]Article{article})
		case "ping":
			if err := conn.WriteJSONLocked(map[string]string{"type": "pong"}); err != nil {
				return err
			}
		case "error":
			errMsg := strings.TrimSpace(msg.Message)
			if errMsg == "" {
				errMsg = msg.Code
			}
			u.hub.SetStatus(func(s *Status) {
				s.LastError = errMsg
				s.Message = "rtpr error"
			})
		}
	}
}

func (u *Upstream) fetchRecent(tickers []string) {
	if u.apiKey == "" {
		return
	}
	tickers = normalizeSubscription(tickers)
	limit := maxInt(u.cfg.RTPR.InitialLimit, 50)
	if hasFirehose(tickers) {
		articles, err := u.fetchArticles("")
		if err != nil {
			u.hub.SetStatus(func(s *Status) { s.LastError = "initial fetch: " + err.Error() })
			return
		}
		if len(articles) > limit {
			articles = articles[:limit]
		}
		u.hub.AddArticles(articles)
		return
	}

	maxTickers := tickers
	if len(maxTickers) > 20 {
		maxTickers = maxTickers[:20]
	}
	merged := make([]Article, 0, len(maxTickers)*limit)
	for _, ticker := range maxTickers {
		articles, err := u.fetchArticles(ticker)
		if err != nil {
			u.hub.SetStatus(func(s *Status) { s.LastError = "fetch " + ticker + ": " + err.Error() })
			continue
		}
		merged = append(merged, articles...)
	}
	sortArticles(merged)
	if len(merged) > limit {
		merged = merged[:limit]
	}
	u.hub.AddArticles(merged)
}

func (u *Upstream) fetchArticles(ticker string) ([]Article, error) {
	base := strings.TrimRight(u.cfg.RTPR.APIBase, "/")
	if base == "" {
		base = "https://api.rtpr.io"
	}
	path := base + "/articles"
	if strings.TrimSpace(ticker) != "" {
		path += "/" + url.PathEscape(strings.ToUpper(strings.TrimSpace(ticker)))
	}
	reqURL, err := url.Parse(path)
	if err != nil {
		return nil, err
	}
	q := reqURL.Query()
	q.Set("limit", strconv.Itoa(maxInt(u.cfg.RTPR.InitialLimit, 50)))
	reqURL.RawQuery = q.Encode()

	req, err := http.NewRequest(http.MethodGet, reqURL.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+u.apiKey)
	resp, err := u.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Articles []Article `json:"articles"`
		Count    int       `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Articles, nil
}

func sendSubscription(conn *lockedConn, tickers []string) error {
	tickers = normalizeSubscription(tickers)
	if err := conn.WriteJSONLocked(map[string]any{"action": "unsubscribe", "tickers": []string{"*"}}); err != nil {
		return err
	}
	return conn.WriteJSONLocked(map[string]any{"action": "subscribe", "tickers": tickers})
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func main() {
	configPath := flag.String("config", "config.yaml", "config file")
	flag.Parse()

	_ = godotenv.Load(".env")
	cfg := defaultConfig()
	if err := loadConfig(*configPath, &cfg); err != nil {
		log.Fatalf("load config: %v", err)
	}
	if envPort := strings.TrimSpace(os.Getenv("PORT")); envPort != "" {
		if p, err := strconv.Atoi(envPort); err == nil {
			cfg.ServerPort = p
		}
	}
	if cfg.ServerPort == 0 {
		cfg.ServerPort = 8086
	}

	hub := NewHub(maxInt(cfg.RTPR.MaxArticles, 500), cfg.RTPR.DefaultTickers)
	upstream := NewUpstream(cfg, os.Getenv("RTPR_API_KEY"), hub)
	hub.onSubscribe = upstream.SetSubscription

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go upstream.Run(ctx)

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.Dir("web")))
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("ws upgrade: %v", err)
			return
		}
		client := &Client{hub: hub, conn: conn, send: make(chan Envelope, 64)}
		hub.Register(client)
		go client.writePump()
		client.readPump()
	})
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, hub.GetStatus())
	})
	mux.HandleFunc("/api/recent", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, Envelope{Type: "snapshot", Articles: hub.Recent(), Status: hub.GetStatus()})
	})
	mux.HandleFunc("/article/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/article/")
		article, ok := hub.GetArticle(id)
		if !ok {
			http.NotFound(w, r)
			return
		}
		if article.URL != "" && r.URL.Query().Get("local") == "" {
			http.Redirect(w, r, article.URL, http.StatusFound)
			return
		}
		renderArticle(w, article)
	})

	addr := fmt.Sprintf(":%d", cfg.ServerPort)
	log.Printf("newstorrent listening on http://localhost%s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func defaultConfig() Config {
	var cfg Config
	cfg.ServerPort = 8086
	cfg.Timezone = "America/New_York"
	cfg.RTPR.APIBase = "https://api.rtpr.io"
	cfg.RTPR.WebSocketURL = "wss://ws.rtpr.io"
	cfg.RTPR.DefaultTickers = []string{"*"}
	cfg.RTPR.InitialLimit = 80
	cfg.RTPR.MaxArticles = 500
	cfg.RTPR.ReconnectMinSeconds = 2
	cfg.RTPR.ReconnectMaxSeconds = 30
	cfg.Logging.Level = "info"
	return cfg
}

func loadConfig(path string, out *Config) error {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return yaml.Unmarshal(b, out)
}

func renderArticle(w http.ResponseWriter, article Article) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	tpl := template.Must(template.New("article").Funcs(template.FuncMap{
		"linkify": linkifyText,
	}).Parse(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{.Title}}</title>
  <link rel="stylesheet" href="/styles.css">
</head>
<body class="articlePage">
  <main class="articleDoc">
    <div class="articleMeta">{{.Ticker}} {{.Exchange}} · {{.Author}} · {{.Created}}</div>
    <h1>{{.Title}}</h1>
    <div class="articleBody">{{linkify .ArticleBody}}</div>
  </main>
</body>
</html>`))
	_ = tpl.Execute(w, article)
}

var articleURLRe = regexp.MustCompile(`(?i)\b(?:https?://|www\.)[^\s<>"']+`)

func linkifyText(text string) template.HTML {
	if text == "" {
		return ""
	}
	var out strings.Builder
	last := 0
	matches := articleURLRe.FindAllStringIndex(text, -1)
	for _, match := range matches {
		start, end := match[0], match[1]
		raw := text[start:end]
		trimmed := strings.TrimRight(raw, ".,;:!?)]]}")
		trailer := raw[len(trimmed):]
		if trimmed == "" {
			continue
		}
		out.WriteString(template.HTMLEscapeString(text[last:start]))
		href := trimmed
		if strings.HasPrefix(strings.ToLower(href), "www.") {
			href = "https://" + href
		}
		out.WriteString(`<a href="`)
		out.WriteString(template.HTMLEscapeString(href))
		out.WriteString(`" target="_blank" rel="noopener noreferrer">`)
		out.WriteString(template.HTMLEscapeString(trimmed))
		out.WriteString(`</a>`)
		out.WriteString(template.HTMLEscapeString(trailer))
		last = end
	}
	out.WriteString(template.HTMLEscapeString(text[last:]))
	return template.HTML(out.String())
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func normalizeArticle(a Article) Article {
	a.Ticker = strings.ToUpper(strings.TrimSpace(a.Ticker))
	a.Exchange = strings.ToUpper(strings.TrimSpace(a.Exchange))
	a.Title = strings.TrimSpace(a.Title)
	a.Author = strings.TrimSpace(a.Author)
	a.Created = strings.TrimSpace(a.Created)
	a.URL = strings.TrimSpace(a.URL)
	a.Tickers = normalizeTickers(a.Tickers)
	if a.Ticker != "" {
		a.Tickers = normalizeTickers(append([]string{a.Ticker}, a.Tickers...))
	}
	if a.ReceivedAt.IsZero() {
		a.ReceivedAt = time.Now()
	}
	if a.ServerSentAtMS > 0 {
		a.LatencyMS = time.Now().UnixMilli() - a.ServerSentAtMS
	}
	a.ID = articleID(a)
	return a
}

func articleID(a Article) string {
	if strings.TrimSpace(a.ID) != "" {
		return strings.TrimSpace(a.ID)
	}
	h := sha1.Sum([]byte(strings.Join([]string{a.Ticker, a.Created, a.Title, a.URL}, "|")))
	return hex.EncodeToString(h[:])[:16]
}

func sortArticles(articles []Article) {
	sort.SliceStable(articles, func(i, j int) bool {
		ti := articleTime(articles[i])
		tj := articleTime(articles[j])
		if ti.Equal(tj) {
			return articles[i].ReceivedAt.After(articles[j].ReceivedAt)
		}
		return ti.After(tj)
	})
}

func articleTime(a Article) time.Time {
	for _, raw := range []string{a.Created, a.RTPRTimestamp} {
		if raw == "" {
			continue
		}
		if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return t
		}
	}
	if !a.ReceivedAt.IsZero() {
		return a.ReceivedAt
	}
	return time.Time{}
}

func parseTickerList(raw string) []string {
	raw = strings.ReplaceAll(raw, "\n", ",")
	raw = strings.ReplaceAll(raw, "\t", ",")
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ';' || r == ' '
	})
	return normalizeTickers(parts)
}

func normalizeSubscription(in []string) []string {
	tickers := normalizeTickers(in)
	if len(tickers) == 0 || hasFirehose(tickers) {
		return []string{"*"}
	}
	return tickers
}

func normalizeTickers(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		s = strings.ToUpper(strings.TrimSpace(s))
		s = strings.TrimPrefix(s, "$")
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func hasFirehose(tickers []string) bool {
	for _, t := range tickers {
		if strings.TrimSpace(t) == "*" {
			return true
		}
	}
	return false
}

func tickersFromAny(v any) []string {
	switch x := v.(type) {
	case []any:
		out := make([]string, 0, len(x))
		for _, item := range x {
			out = append(out, fmt.Sprint(item))
		}
		return out
	case []string:
		return x
	case string:
		return parseTickerList(x)
	default:
		return nil
	}
}

func firstNonBlank(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func withAPIKey(rawURL, apiKey string) (string, error) {
	if rawURL == "" {
		rawURL = "wss://ws.rtpr.io"
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("apiKey", apiKey)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
