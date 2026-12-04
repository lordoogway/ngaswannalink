import asyncio
import json
import time
from dataclasses import dataclass
from typing import Optional
import websockets
from rich.console import Console
from rich.live import Live
from rich.table import Table

console = Console()

CHAINS = {
    "ethereum": {"type": "evm", "url": "wss://ethereum-rpc.publicnode.com"},
    "base": {"type": "evm", "url": "wss://base-rpc.publicnode.com"},
    "arbitrum": {"type": "evm", "url": "wss://arbitrum-one-rpc.publicnode.com"},
    "solana": {"type": "sol", "url": "wss://api.mainnet-beta.solana.com"},
}

@dataclass
class UnifiedBlock:
    chain: str
    height: int
    block_hash: str
    tx_count: Optional[int]
    timestamp: float

latest_blocks: dict[str, UnifiedBlock] = {}
recent_feed: list[UnifiedBlock] = []

async def stream_evm(chain_name: str, ws_url: str):
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20) as ws:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": ["newHeads"],
                }))
                await ws.recv()

                async for raw_msg in ws:
                    message = json.loads(raw_msg)
                    if "params" in message:
                        header = message["params"]["result"]
                        record_block(UnifiedBlock(
                            chain=chain_name,
                            height=int(header["number"], 16),
                            block_hash=header["hash"][:16] + "...",
                            tx_count=None,
                            timestamp=time.time(),
                        ))
        except Exception as e:
            console.log(f"[red][{chain_name}] Reconnecting after error: {e}[/red]")
            await asyncio.sleep(3)

async def stream_solana(chain_name: str, ws_url: str):
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20) as ws:
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "slotSubscribe",
                }))
                await ws.recv()

                async for raw_msg in ws:
                    message = json.loads(raw_msg)
                    if "params" in message:
                        slot_info = message["params"]["result"]
                        # slotSubscribe carries no block hash or tx count, so show the parent slot instead
                        record_block(UnifiedBlock(
                            chain=chain_name,
                            height=slot_info["slot"],
                            block_hash=f"parent:{slot_info['parent']}",
                            tx_count=None,
                            timestamp=time.time(),
                        ))
        except Exception as e:
            console.log(f"[red][{chain_name}] Reconnecting after error: {e}[/red]")
            await asyncio.sleep(3)

def record_block(block: UnifiedBlock):
    latest_blocks[block.chain] = block
    recent_feed.insert(0, block)
    if len(recent_feed) > 15:
        recent_feed.pop()

def render_dashboard() -> Table:
    table = Table(title="ngaswannalink // Block Firehose", expand=True)
    table.add_column("Chain", style="bold red", width=12)
    table.add_column("Block", style="bold white", width=16)
    table.add_column("Hash", width=22)
    table.add_column("Age", justify="right", width=10)

    now = time.time()
    for block in recent_feed:
        table.add_row(
            block.chain.upper(),
            f"{block.height:,}",
            block.block_hash,
            f"{now - block.timestamp:.1f}s",
        )
    return table

async def main():
    listeners = []
    for name, cfg in CHAINS.items():
        stream = stream_evm if cfg["type"] == "evm" else stream_solana
        listeners.append(asyncio.create_task(stream(name, cfg["url"])))

    with Live(render_dashboard(), refresh_per_second=4) as live:
        while True:
            live.update(render_dashboard())
            await asyncio.sleep(0.25)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[red]Firehose stopped.[/red]")
