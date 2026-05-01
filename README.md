# newstorrent

Real-time RTPR news stream for daytrading. The Go server connects to RTPR with your API key, keeps the key off the browser, and streams normalized news items to the web UI.

## Setup

1. `cp .env.example .env`
2. Set `RTPR_API_KEY` in `.env`
3. Adjust `config.yaml` if needed
4. `make run`
5. Open http://localhost:8090

Defaults to RTPR firehose mode. Use the ticker input to replace the subscription with one ticker or a comma/space separated list, or click `Firehose` to return to all tickers.
