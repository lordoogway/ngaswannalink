import asyncio
from rich.console import Console
from rich.layout import Layout
from rich.live import Live

import erc20
import firehose
import mempool
import solana_whales
import whales

console = Console()

def render_layout() -> Layout:
    layout = Layout()
    layout.split_column(
        Layout(firehose.render_dashboard(), name="firehose"),
        Layout(whales.render_table(), name="whales"),
        Layout(erc20.render_table(), name="erc20"),
        Layout(mempool.render_table(), name="mempool"),
        Layout(solana_whales.render_table(), name="solana"),
    )
    return layout

async def main():
    listeners = []
    for name, cfg in firehose.CHAINS.items():
        stream = firehose.stream_evm if cfg["type"] == "evm" else firehose.stream_solana
        listeners.append(asyncio.create_task(stream(name, cfg["url"])))
    for name, cfg in whales.CHAINS.items():
        listeners.append(asyncio.create_task(whales.watch_whales(name, cfg["url"], cfg["min_eth"])))
    for name, cfg in erc20.CHAINS.items():
        listeners.append(asyncio.create_task(erc20.watch_tokens(name, cfg)))
    listeners.append(asyncio.create_task(mempool.watch_mempool()))
    listeners.append(asyncio.create_task(solana_whales.watch_solana_usdc()))

    with Live(render_layout(), refresh_per_second=4, screen=True) as live:
        while True:
            live.update(render_layout())
            await asyncio.sleep(0.25)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        console.print("\n[red]ngaswannalink stopped.[/red]")
