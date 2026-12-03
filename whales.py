import asyncio
import json
import time
import websockets
from rich.console import Console    
from rich.live import Live
from rich.table import Table

console = Console()

# chain free btw

CHAINS = {
    "ethereum": {"url": "wss://ethereum-rpc.publicnode.com", "min_eth": 10.0},
    "base": {"url": "wss://base-rpc.publicnode.com", "min_eth": 5.0},
    "arbitrum": {"url": "wss://arbitrum-one-rpc.publicnode.com", "min_eth": 5.0},
}

whale_txs: list[dict] = []

async def watch_whales(chain_name: str, ws_url: str, min_eth: float):
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20, max_size=None) as ws:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": ["newHeads"],
                }))
                await ws.recv()

                async for raw_msg in ws:
                    data = json.loads(raw_msg)
                    if "params" in data:
                        block_hash = data["params"]["result"]["hash"]
                        await ws.send(json.dumps({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "eth_getBlockByHash",
                            "params": [block_hash, True],
                        }))
                    elif data.get("id") == 2 and data.get("result"):
                        txs = data["result"].get("transactions", [])
                        for tx in txs:
                            value_eth = int(tx["value"], 16) / 1e18
                            if value_eth >= min_eth:
                                whale_txs.insert(0, {
                                    "chain": chain_name,
                                    "hash": tx["hash"][:14] + "...",
                                    "from": tx["from"][:10] + "...",
                                    "to": (tx["to"][:10] + "...") if tx.get("to") else "CONTRACT_CREATE",
                                    "value": value_eth,
                                    "time": time.time(),
                                })
                                if len(whale_txs) > 20:
                                    whale_txs.pop()
        except Exception as e:
            console.log(f"[red][{chain_name}] Reconnecting: {e}[/red]")
            await asyncio.sleep(3)

# render table fuck around with coors if u wanna

def render_table() -> Table:
    table = Table(title="ngaswannalink // Live Whale Radar", expand=True)
    table.add_column("Chain", style="bold red", width=10)
    table.add_column("Amount (ETH)", style="bold white", justify="right", width=14)
    table.add_column("From", style="white", width=14)
    table.add_column("To", style="white", width=16)
    table.add_column("Tx Hash", style="dim", width=18)

    for tx in whale_txs:
        table.add_row(
            tx["chain"].upper(),
            f"{tx['value']:,.2f}",
            tx["from"],
            tx["to"],
            tx["hash"],
        )
    return table

async def main():
    tasks = [
        asyncio.create_task(watch_whales(name, cfg["url"], cfg["min_eth"]))
        for name, cfg in CHAINS.items()
    ]

    with Live(render_table(), refresh_per_second=4) as live:
        while True:
            live.update(render_table())
            await asyncio.sleep(0.25)

# MAIN

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[yellow]Whale radar stopped.[/yellow]")
