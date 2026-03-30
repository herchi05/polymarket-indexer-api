# 1) Top traders
# Query params:
#   limit: default 100, max 500
#   sort: pnl | volume | trades

curl 'http://localhost:3000/traders/top'
curl 'http://localhost:3000/traders/top?limit=100'
curl 'http://localhost:3000/traders/top?limit=100&sort=pnl'
curl 'http://localhost:3000/traders/top?limit=50&sort=volume'
curl 'http://localhost:3000/traders/top?limit=25&sort=trades'


# 2) Single trader stats
# Returns trader summary, pnl, volume, trade_count, wins, losses, win_rate, etc.

curl 'http://localhost:3000/traders/0xabc123def4567890abc123def4567890abc123de'


# 3) Trader PnL breakdown by market
# Query params:
#   resolved: true to show only resolved markets
#   limit: default 100, max 1000

curl 'http://localhost:3000/traders/0xabc123def4567890abc123def4567890abc123de/pnl'
curl 'http://localhost:3000/traders/0xabc123def4567890abc123def4567890abc123de/pnl?limit=100'
curl 'http://localhost:3000/traders/0xabc123def4567890abc123def4567890abc123de/pnl?resolved=true'
curl 'http://localhost:3000/traders/0xabc123def4567890abc123def4567890abc123de/pnl?resolved=true&limit=200'


# 4) Trader open positions
# Current open positions only

curl 'http://localhost:3000/traders/0xabc123def4567890abc123def4567890abc123de/positions'


# 5) Market details
# Returns market info plus resolution status if resolved

curl 'http://localhost:3000/markets/0xmarketconditionid'