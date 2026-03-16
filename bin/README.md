# bin/ — IBKR CLI Tools

## MCP Wrappers (preferred)

These scripts call the IBKR MCP server (`http://127.0.0.1:8000/sse`) via `mcp-query`.
They do **not** open direct TWS connections, avoiding clientId conflicts.

| Script | MCP Tool | Description |
|--------|----------|-------------|
| `mcp-query <tool> [json]` | any | Generic tool caller — the core client |
| `mcp-account` | `ib_account_summary` | Account balances, NLV, margin, buying power |
| `mcp-positions` | `ib_positions` | All positions with P&L |
| `mcp-orders` | `ib_open_orders` | Currently open/pending orders |
| `mcp-quote <sym> [type]` | `ib_market_data` | Real-time quote (default: STK) |
| `mcp-fills [days]` | `ib_executions` | Execution/fill history (default: 1 day) |
| `mcp-pnl` | `ib_pnl` | Daily P&L summary |

### Server management

| Script | Description |
|--------|-------------|
| `mcp-start` | Start the ibkr-mcp systemd service |
| `mcp-stop` | Stop the ibkr-mcp systemd service |
| `mcp-status` | Check service status + recent logs |

### Checking if the MCP server is running

```bash
bin/mcp-status
# or directly:
systemctl --user status ibkr-mcp
```

## Legacy Direct Scripts (deprecated)

These scripts connect **directly** to TWS via `ib_insync`, which can cause clientId
conflicts with the MCP server. They print a deprecation warning on every run.

| Script | MCP Equivalent | Description |
|--------|----------------|-------------|
| `ib-account` | `mcp-account` | Account summary |
| `ib-positions` | `mcp-positions` | Positions with spread detection |
| `ib-cancel-all` | `mcp-query ib_cancel_all_orders '{"confirm": true}'` | Cancel all open orders |
| `ib-spread-list` | `mcp-query ib_contract_details '{"symbol":"CL","sec_type":"FUT"}'` | List futures expiries |
| `ib-spread-quote` | `mcp-query ib_market_data '{"symbol":"CL","sec_type":"FUT"}'` | Calendar spread quote |
| `ib-spread-margin` | `mcp-query ib_spread_margin_check '{"symbol":"CL",...}'` | Spread margin check |
| `ib-spread-order` | `mcp-query ib_prepare_spread_order '{"symbol":"CL",...}'` | Place spread order |

## Shared Module: ib_connect.py

`ib_connect.py` is the shared connection library used **only** by the legacy `ib-*` scripts.
It provides IB connection management, account filtering, contract builders, and audit logging.
The MCP wrappers do **not** use it — they communicate with the MCP server over HTTP/SSE instead.
