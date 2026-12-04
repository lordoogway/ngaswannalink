import asyncio
import json
import time
import urllib.request
import websockets
from rich.console import Console
from rich.live import Live
from rich.table import Table

console = Console()

WS_URL = "wss://api.mainnet-beta.solana.com"
RPC_URL = "https://api.mainnet-beta.solana.com"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
MIN_USD = 50000.0
MAX_FETCHES = 4

sol_whales: list[dict] = []
fetches: set[asyncio.Task] = set()

def fetch_transaction(signature: str) -> dict | None:
    body = json.dumps({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [signature, {
            "encoding": "jsonParsed",
            "commitment": "confirmed",
            "maxSupportedTransactionVersion": 0,
        }],
    }).encode()
    request = urllib.request.Request(RPC_URL, body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response).get("result")

def usdc_deltas_by_owner(meta: dict) -> dict[str, float]:
    deltas: dict[str, float] = {}
    for sign, balances in ((-1, meta["preTokenBalances"]), (1, meta["postTokenBalances"])):
        for balance in balances:
            if balance["mint"] != USDC_MINT:
                continue
            owner = balance["owner"]
            deltas[owner] = deltas.get(owner, 0.0) + sign * float(balance["uiTokenAmount"]["uiAmountString"])
    return deltas

async def record_transfer(signature: str):
    try:
        transaction = await asyncio.to_thread(fetch_transaction, signature)
    except OSError:
        # public RPC 429s constantly; a missed transfer is fine
        return
    if not transaction or not transaction.get("meta"):
        return

    deltas = usdc_deltas_by_owner(transaction["meta"])
    if len(deltas) < 2:
        return
    receiver = max(deltas, key=deltas.get)
    sender = min(deltas, key=deltas.get)
    amount = deltas[receiver]
    if amount < MIN_USD:
        return

    sol_whales.insert(0, {
        "amount": amount,
        "from": sender[:10] + "...",
        "to": receiver[:10] + "...",
        "signature": signature[:14] + "...",
        "time": time.time(),
    })
    if len(sol_whales) > 20:
        sol_whales.pop()

async def watch_solana_usdc():
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, max_size=None) as ws:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "logsSubscribe",
                    "params": [{"mentions": [USDC_MINT]}, {"commitment": "confirmed"}],
                }))
                await ws.recv()

                async for raw_msg in ws:
                    message = json.loads(raw_msg)
                    if "params" not in message:
                        continue
                    logged = message["params"]["result"]["value"]
                    if logged["err"] or len(fetches) >= MAX_FETCHES:
                        continue
                    fetch = asyncio.create_task(record_transfer(logged["signature"]))
                    fetches.add(fetch)
                    fetch.add_done_callback(fetches.discard)
        except Exception as e:
            console.log(f"[red][solana] Reconnecting: {e}[/red]")
            await asyncio.sleep(3)

def render_table() -> Table:
    table = Table(title="ngaswannalink // Solana USDC Whales", expand=True)
    table.add_column("Amount (USD)", style="bold yellow", justify="right", width=16)
    table.add_column("From", style="white", width=14)
    table.add_column("To", style="white", width=14)
    table.add_column("Signature", style="dim", width=18)

    for transfer in sol_whales:
        table.add_row(
            f"${transfer['amount']:,.2f}",
            transfer["from"],
            transfer["to"],
            transfer["signature"],
        )
    return table

async def main():
    listener = asyncio.create_task(watch_solana_usdc())

    with Live(render_table(), refresh_per_second=4) as live:
        while True:
            live.update(render_table())
            await asyncio.sleep(0.25)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[yellow]Solana whale watcher stopped.[/yellow]")
