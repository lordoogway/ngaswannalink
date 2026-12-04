import asyncio
import json
import time
import websockets
from rich.console import Console
from rich.live import Live
from rich.table import Table

console = Console()

WS_URL = "wss://ethereum-rpc.publicnode.com"
MIN_ETH = 10.0
MAX_IN_FLIGHT = 50

pending_whales: list[dict] = []

async def watch_mempool(ws_url: str = WS_URL, min_eth: float = MIN_ETH):
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20, max_size=None) as ws:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": ["newPendingTransactions"],
                }))
                await ws.recv()

                in_flight: set[int] = set()
                next_request_id = 2

                async for raw_msg in ws:
                    message = json.loads(raw_msg)
                    if "params" in message:
                        # hashes arrive faster than lookups return; dropping some beats falling behind
                        if len(in_flight) >= MAX_IN_FLIGHT:
                            continue
                        in_flight.add(next_request_id)
                        await ws.send(json.dumps({
                            "jsonrpc": "2.0",
                            "id": next_request_id,
                            "method": "eth_getTransactionByHash",
                            "params": [message["params"]["result"]],
                        }))
                        next_request_id += 1
                    elif message.get("id") in in_flight:
                        in_flight.discard(message["id"])
                        # null when the tx was already mined or replaced
                        tx = message.get("result")
                        if not tx:
                            continue
                        value_eth = int(tx["value"], 16) / 1e18
                        if value_eth < min_eth:
                            continue
                        pending_whales.insert(0, {
                            "hash": tx["hash"][:14] + "...",
                            "from": tx["from"][:10] + "...",
                            "to": (tx["to"][:10] + "...") if tx.get("to") else "CONTRACT_CREATE",
                            "value": value_eth,
                            "gwei": int(tx.get("maxFeePerGas") or tx["gasPrice"], 16) / 1e9,
                            "time": time.time(),
                        })
                        if len(pending_whales) > 20:
                            pending_whales.pop()
        except Exception as e:
            console.log(f"[red][mempool] Reconnecting: {e}[/red]")
            await asyncio.sleep(3)

def render_table() -> Table:
    table = Table(title="ngaswannalink // Pending Whale Mempool", expand=True)
    table.add_column("Amount (ETH)", style="bold white", justify="right", width=14)
    table.add_column("Max Fee (gwei)", style="yellow", justify="right", width=14)
    table.add_column("From", style="white", width=14)
    table.add_column("To", style="white", width=16)
    table.add_column("Tx Hash", style="dim", width=18)

    for tx in pending_whales:
        table.add_row(
            f"{tx['value']:,.2f}",
            f"{tx['gwei']:,.1f}",
            tx["from"],
            tx["to"],
            tx["hash"],
        )
    return table

async def main():
    listener = asyncio.create_task(watch_mempool())

    with Live(render_table(), refresh_per_second=4) as live:
        while True:
            live.update(render_table())
            await asyncio.sleep(0.25)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[yellow]Mempool watcher stopped.[/yellow]")
