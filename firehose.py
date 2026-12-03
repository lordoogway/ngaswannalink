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

# Free public websocket endpoints btw 
CHAINS = {
    "ethereum": {"type": "evm", "url": "wss://://publicnode.com"},
    "base": {"type": "evm", "url": "wss://://publicnode.com"},
    "arbitrum": {"type": "evm", "url": "wss://://publicnode.com"},
    "solana": {"type": "sol", "url": "wss://://solana.com"},
}

@dataclass
class UnifiedBlock:
    chain: str
    height: int
    block_hash: str
    tx_count: Optional[int]
    timestamp: float

# Keep latest block in memory
latest_blocks: dict[str, UnifiedBlock] = {}
recent_feed: list[UnifiedBlock] = []

async def stream_evm(chain_name: str, ws_url: str):
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20) as ws:
                sub_req = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "eth_subscribe",
                    "params": ["newHeads"],
    }
                await ws.send(json.dumps(sub_req))
                await ws.recv()

                async for raw_msg in ws:
                    data = json.loads(raw_msg)
                    if "params" in data:
                        header = data["params"]["result"]
                        block = UnifiedBlock(
                            chain=chain_name,
                            height=int(header["number"], 16),
                            block_hash=header["hash"][:16] + "...",
                            tx_count=None,
                            timestamp=time.time(),
                        )
                        record_block(block)

        except Exception as e:
            console.log(f"[red][{chain_name}] Reconnecting after error: {e}[/red]")       
            await asyncio.sleep(3)

async def stream_solana(chain_name: str, ws_url: str):
    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20) as ws:
                sub_req = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "slotSubscribe",
    }
                await ws.send(json.dumps(sub_req))
                await ws.recv()

                async for raw_msg in ws:
                    data = json.loads(raw_msg)
                    if "params" in data:
                        slot_info = data["params"]["result"]
                        block = UnifiedBlock(
                            chain=chain_name,
                            height=slot_info["slot"],
                            block_hash=f"parent:{slot_info['parent']}",
                            tx_count=None,
                            timestamp=time.time(),
                        )
                        record_block(block)
        except Exception as e:
            console.log(f"[red][{chain_name}] Reconnecting after error: {e}[/red]")
            await asyncio.sleep(3)

def record_block(block: UnifiedBlock):
    latest_blocks[block.chain] = block
    recent_feed.insert(0, block)
    if len(recent_feed) > 15:
        recent_feed.pop()

# dashboard osc so u can just fuck around with it until you find something you like

def render_dashboard() -> Table:
    table = Table(table="ngaswannalink", expand=True)
    table.add_column("Chain", style="bold red", width=12)
    table.add_column("Block", style="bold white", width=16)
    table.add_column("Hash", style="", width=22)
    table.add_column("Age/s", justify="right", width=10)

    now = time.time()
    for b in recent_feed:
        age = f"{now - b.timestamp: .1f}s"
        table.add_row(b.chain.upper(), f"{b.height:,}", b.block_hash, age)

    return table

async def main():
    tasks = []
    for name, cfg in CHAINS.items():
        if cfg["type"] == "evm":
            tasks.append(asyncio.create_task(stream_evm(name, cfg["url"])))
        elif cfg["type"] == "sol":
            tasks.append(asyncio.create_task(stream_solana(name, cfg["url"]))) 

    with Live(render_dashboard(), refresh_per_second=44) as live:
        while True:
            live.update(render_dashboard())
            await asyncio.sleep(0.25)

# MAIN

if __name__ == "__name__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[red]Firehose stopped.[/red]")


                         
