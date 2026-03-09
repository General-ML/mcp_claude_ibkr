# claude-tws-connect

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/downloads/)
[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-pink?logo=github)](https://github.com/sponsors/danielkristofik)

MCP (Model Context Protocol) server that connects [Claude](https://claude.ai) to [Interactive Brokers TWS](https://www.interactivebrokers.com/en/trading/tws.php) via `ib_insync`. Use natural language to check your portfolio, pull market data, and place orders — all from Claude Desktop, Claude Code, or any MCP-compatible client.

## Quick Start

**macOS:**
```bash
git clone https://github.com/danielkristofik/mcp_claude_ibkr.git
cd mcp_claude_ibkr
./install.sh
```

**Linux (Ubuntu/Debian):**
```bash
git clone https://github.com/danielkristofik/mcp_claude_ibkr.git
cd mcp_claude_ibkr
./install-linux.sh
```

The installer will:
1. Find or install Python 3.10+
2. Create a virtual environment and install dependencies
3. Let you choose Paper or Live trading port
4. Configure Claude Desktop automatically
5. Configure Claude Code (CLI) if installed

## Features

| Tool | Description | Read-only |
|---|---|---|
| `ib_account_summary` | Account overview — liquidation value, cash, margin, buying power | Yes |
| `ib_positions` | Portfolio positions with market value and P&L | Yes |
| `ib_pnl` | Daily P&L — realized and unrealized | Yes |
| `ib_fundamental_data` | Fundamentals — P/E, EPS, market cap, dividends, 52-week range | Yes |
| `ib_margin_impact` | Margin impact estimate for a hypothetical order (what-if) | Yes |
| `ib_market_data` | Real-time snapshot (bid/ask/last/volume) + Greeks for options | Yes |
| `ib_historical_data` | Historical OHLCV bars | Yes |
| `ib_scanner` | Market scanner (top gainers, losers, most active, etc.) | Yes |
| `ib_contract_details` | Contract details | Yes |
| `ib_option_chains` | Option expirations and strikes | Yes |
| `ib_open_orders` | Active orders | Yes |
| `ib_executions` | Today's executions / fills | Yes |
| `ib_prepare_order` | Prepare an order for review (step 1/2) | Yes |
| `ib_submit_order` | Submit a confirmed order (step 2/2) | **No** |
| `ib_cancel_order` | Cancel an active order | **No** |
| `ib_managed_accounts` | List managed accounts (with blocked account filtering) | Yes |
| `ib_prepare_spread_order` | Prepare a calendar spread (BAG) order (step 1/2) | Yes |
| `ib_submit_spread_order` | Submit a confirmed spread order (step 2/2) | **No** |
| `ib_spread_margin_check` | What-if margin check for calendar spreads | Yes |
| `ib_cancel_all_orders` | Cancel all open orders (orphaned order cleanup) | **No** |
| `ib_positions_summary` | Spread-aware position grouping with net exposure | Yes |

### Order Safety

Orders use a **two-step confirmation flow**:

1. `ib_prepare_order` — validates the contract, builds the order, and returns a **confirmation token**
2. Claude shows the order details to you and waits for explicit approval
3. `ib_submit_order` — submits the order only after confirmation (token expires in 5 minutes)

## Manual Installation

### Prerequisites

- Python 3.10+
- TWS or IB Gateway running and logged in
- TWS API enabled (Edit → Global Configuration → API → Settings)

### Setup

```bash
git clone https://github.com/danielkristofik/mcp_claude_ibkr.git
cd mcp_claude_ibkr

# Create virtual environment
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### Claude Desktop Configuration

Edit `~/Library/Application Support/Claude/claude_desktop_config.json` (macOS) and add the IBKR server:

```json
{
  "mcpServers": {
    "ibkr": {
      "command": "/FULL/PATH/TO/claude-tws-connect/venv/bin/python",
      "args": ["/FULL/PATH/TO/claude-tws-connect/ibkr_mcp.py"]
    }
  }
}
```

> **Important:** Use the full absolute path to the Python binary inside the venv.

See [`claude_desktop_config_example.json`](claude_desktop_config_example.json) for a complete example.

### Claude Code (CLI) Setup

If you use [Claude Code](https://docs.anthropic.com/en/docs/claude-code), the MCP server can be configured with a single command:

```bash
claude mcp add --transport stdio --scope user ibkr -- /FULL/PATH/TO/claude-tws-connect/venv/bin/python /FULL/PATH/TO/claude-tws-connect/ibkr_mcp.py
```

Alternatively, this repository includes a `.mcp.json` file that makes the MCP server available automatically when you open the project directory in Claude Code — no manual configuration needed.

### Verify

Restart Claude Desktop. The `ib_*` tools should appear in the tools list. Try:

```
"Show me my account summary"
"What positions do I have?"
"Get historical data for AAPL for the last month"
```

## Configuration

The server loads config in two layers:
1. **`config.json`** — Template with safe defaults (committed to repo)
2. **`config.local.json`** — Your private settings (gitignored, never committed)

`config.local.json` overrides any keys from `config.json`.

### config.json (template)

```json
{
  "tws_host": "127.0.0.1",
  "tws_port": 7496,
  "client_id": 10,
  "connect_timeout": 10,
  "pending_order_ttl_seconds": 300,
  "default_account": "",
  "blocked_accounts": []
}
```

### config.local.json (private, gitignored)

Create this file for your real settings:

```json
{
  "tws_host": "192.168.1.100",
  "tws_port": 7496,
  "default_account": "U1234567",
  "blocked_accounts": ["F9999999"]
}
```

| Key | Description |
|---|---|
| `tws_host` | TWS/Gateway IP. Use `127.0.0.1` for local, or a Tailscale/VPN IP for remote |
| `tws_port` | `7496` = TWS Live, `7497` = TWS Paper, `4001` = Gateway Live, `4002` = Gateway Paper |
| `client_id` | Unique client ID (avoid conflicts with other API connections) |
| `default_account` | Account ID for all orders. Required for multi-account setups |
| `blocked_accounts` | Account IDs to hide from tools (e.g. unapproved sub-accounts) |

### TWS Setup

In TWS: **Edit → Global Configuration → API → Settings**:
- Enable ActiveX and Socket Clients
- Socket port: **7496** (live) or **7497** (paper)
- Uncheck "Read-Only API" if you want to place orders
- Add `127.0.0.1` (or your connecting IP) to Trusted IPs

### Remote TWS (Tailscale / VPN / SSH)

For remote TWS via Tailscale or VPN, set `tws_host` in `config.local.json` to the remote machine's IP:

```json
{
  "tws_host": "100.x.x.x",
  "tws_port": 7496
}
```

Add the connecting machine's IP to TWS Trusted IPs.

Alternatively, use an SSH tunnel:

```bash
ssh -L 7496:127.0.0.1:7496 user@remote-server
```

### Calendar Spread Orders

Calendar spreads **must** use native BAG orders — never submit individual legs:

```
"Check margin for a CL May/Aug calendar spread"
"Prepare a SELL 2 CL 202605/202608 calendar spread"
```

The spread tools build proper BAG contracts that IB's margin engine evaluates as a single position. Individual leg orders on margin-constrained accounts will be rejected.

## Troubleshooting

| Problem | Solution |
|---|---|
| Connection refused | Make sure TWS is running and API is enabled |
| Port conflict | Run `lsof -i :7496` to check if something else is using the port |
| No data | A market data subscription is required for the given contract |
| Timeout | Increase `CONNECT_TIMEOUT` or check your network connection |
| Token expired | Re-run `ib_prepare_order` — tokens are valid for 5 minutes |

## Support

If you find this project useful, consider supporting its development:

- [GitHub Sponsors](https://github.com/sponsors/danielkristofik)
- [Buy Me a Coffee](https://buymeacoffee.com/PLACEHOLDER) *(link coming soon)*
- [Ko-fi](https://ko-fi.com/PLACEHOLDER) *(link coming soon)*

## Disclaimer

This software is provided for **educational and informational purposes only**. It is **not financial advice**. Trading securities involves significant risk and may result in the loss of your invested capital.

The authors and contributors are **not responsible** for any financial losses, damages, or other consequences resulting from the use of this software. **Use at your own risk.** Always do your own research and consult a qualified financial advisor before making trading decisions.

This project is not affiliated with, endorsed by, or connected to Interactive Brokers LLC.

## License

[MIT](LICENSE) — Copyright (c) 2025 Daniel Kristofik
