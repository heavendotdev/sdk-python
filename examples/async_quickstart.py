"""Run hvn auth login once or set HEAVEN_API_KEY.

It needs pip install "heaven-sdk[async]"."""
import asyncio

from heaven import AsyncHeaven


async def main(client: AsyncHeaven) -> None:
    async with client:
        async with await client.sandboxes.create() as box:
            system, folder = await asyncio.gather(box.exec("uname -s"), box.exec_argv(["pwd"]))
            for job in (system, folder):
                if job.exit_code != 0:
                    raise RuntimeError(job.stderr)
                print(job.stdout, end="")


if __name__ == "__main__":
    asyncio.run(main(AsyncHeaven()))
