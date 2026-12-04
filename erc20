import asyncio
import json
import time
import websockets
from rich.console import Console
from rich.live import Live
from rich.table import Table

console = Console()

# keccak256("Transfer(address,address,uint256)")
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

CHAINS = {
    "ethereum": {
        "url": "wss://ethereum-rpc.publicnode.com",
        "min_usd": 50000.0,
        "tokens": {
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": ("USDC", 6),
            "0xdac17f958d2ee523a2206206994597c13d831ec7": ("USDT", 6),
        },
    },
    "base": {
        "url": "wss://base-rpc.publicnode.com",
        "min_usd": 25000.0,
        "tokens": {
            "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913": ("USDC", 6),
        },
    },
    "arbitrum": {
        "url": "wss://arbitrum-one-rpc.publicnode.com",
        "min_usd": 25000.0,
        "tokens": {
            "0xaf88d065e77c8cc2239327c5edb3a432268e5831": ("USDC", 6),
            "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": ("USDT", 6),
        },
    },
    "polygon": {
        "url": "wss://polygon-bor-rpc.publicnode.com",
        "min_usd": 25000.0,
        "tokens": {
            "0x3c499c542cef5e3811e1192ce70d8cc03d5c3359": ("USDC", 6),
            "0xc2132d05d31c914a87c6611c10748aeb04b58e8f": ("USDT", 6),
        },
    },
}

token_whales: list[dict] = []

async def watch_tokens(chain_name: str, cfg: dict):
    token_addresses = list(cfg["tokens"])
    while True:
        try:
            async with websockets.connect(cfg["url"], ping_interval=20, max_size=None) as ws:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": [
                        "logs",
                        {
                            "address": token_addresses,
                            "topics": [TRANSFER_TOPIC],
                        },
                    ],
                }))
                await ws.recv()

                async for raw_msg in ws:
                    message = json.loads(raw_msg)
                    if "params" not in message:
                        continue

                    log = message["params"]["result"]
                    topics = log.get("topics", [])
                    # ERC-721 reuses the Transfer topic but indexes the token id as a 4th topic
                    if len(topics) != 3:
                        continue

                    symbol, decimals = cfg["tokens"][log["address"].lower()]
                    amount = int(log["data"], 16) / 10 ** decimals
                    if amount < cfg["min_usd"]:
                        continue

                    token_whales.insert(0, {
                        "chain": chain_name,
                        "token": symbol,
                        "amount": amount,
                        "from": "0x" + topics[1][-40:][:8] + "...",
                        "to": "0x" + topics[2][-40:][:8] + "...",
                        "hash": log["transactionHash"][:14] + "...",
                        "time": time.time(),
                    })
                    if len(token_whales) > 20:
                        token_whales.pop()
        except Exception as e:
            console.log(f"[red][{chain_name}] Reconnecting: {e}[/red]")
            await asyncio.sleep(3)

def render_table() -> Table:
    table = Table(title="ngaswannalink // Live Stablecoin Whale Decoder", expand=True)
    table.add_column("Chain", style="bold cyan", width=10)
    table.add_column("Token", style="bold green", width=8)
    table.add_column("Amount (USD)", style="bold yellow", justify="right", width=16)
    table.add_column("From", style="white", width=14)
    table.add_column("To", style="white", width=14)
    table.add_column("Tx Hash", style="dim", width=18)

    for tx in token_whales:
        table.add_row(
            tx["chain"].upper(),
            tx["token"],
            f"${tx['amount']:,.2f}",
            tx["from"],
            tx["to"],
            tx["hash"],
        )
    return table

async def main():
    listeners = [
        asyncio.create_task(watch_tokens(name, cfg))
        for name, cfg in CHAINS.items()
    ]

    with Live(render_table(), refresh_per_second=4) as live:
        while True:
            live.update(render_table())
            await asyncio.sleep(0.25)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[yellow]Token decoder stopped.[/yellow]")
