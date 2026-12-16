"""Run hvn auth login once or set HEAVEN_API_KEY."""
from heaven import Heaven


def main(client: Heaven) -> None:
    api = client.sandboxes
    with api.create(seconds=60) as box:
        job = box.exec("uname -s", wait=False)
        result = box.result(job.job).wait()
        if result.exit_code != 0:
            raise RuntimeError(result.text)
        print(result.text, end="")


if __name__ == "__main__":
    main(Heaven())
