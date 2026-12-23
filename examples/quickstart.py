"""Run hvn auth login once or set HEAVEN_API_KEY."""
from heaven import Heaven


def main(client: Heaven) -> None:
    with client.sandboxes.create(stop_after_seconds=300) as box:
        job = box.exec("uname -s")
        if job.exit_code != 0:
            raise RuntimeError(job.stderr)
        print(job.stdout, end="")


if __name__ == "__main__":
    main(Heaven())
