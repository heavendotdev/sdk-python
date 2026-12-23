#!/usr/bin/env bash
# Tests the Python SDK, then builds its wheel, installs it into an empty
# virtual environment and checks it from outside the repository: the
# tests again against the installed package, the examples against a
# loopback stand-in, and the README's first example and the examples
# with pyright and mypy --strict, for Python 3.10 and for this Python
# (pyright only, for 3.9). The environment gets nothing else at first, as
# with pip install heaven-sdk, and then the async extra for the tests of
# AsyncHeaven.
# Type checkers only trust what an installed package exports, so a check
# of src/ would pass when users' checks fail.
#
#   sdk/python/script/check.sh
#   PYTHON=/path/to/python3.9 sdk/python/script/check.sh
#
# The build, the type checkers and the async extra come from PyPI at the
# versions below, once, and are kept in ~/.cache/heaven-sdk. Once they are
# there the check downloads nothing. pyright also needs Node.js on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON=${PYTHON:-python3}
"$PYTHON" --version
pins="setuptools==84.2.1 mypy==2.5.0 pyright==1.1.414"
async_pins="httpx==0.28.1"  # the last for Python 3.9

echo "== tests against this checkout"
"$PYTHON" -B -m unittest discover -v -s tests

work=$(mktemp -d "${TMPDIR:-/tmp}/heaven-python-sdk.XXXXXX")
trap 'rm -rf "$work"' EXIT

tools=${XDG_CACHE_HOME:-$HOME/.cache}/heaven-sdk/python-tools-$(echo "$pins $(python3 -V)" | cksum | cut -d' ' -f1)
if [[ ! -x $tools/ready ]]; then
    echo "== tools: $pins"
    rm -rf "$tools"
    python3 -m venv "$tools"
    # shellcheck disable=SC2086
    "$tools/bin/python" -m pip install -q --disable-pip-version-check $pins
    printf '#!/bin/sh\n' >"$tools/ready" && chmod +x "$tools/ready"
fi

extra=${XDG_CACHE_HOME:-$HOME/.cache}/heaven-sdk/python-async-$(echo "$async_pins $("$PYTHON" -V)" | cksum | cut -d' ' -f1)
if [[ ! -x $extra/ready ]]; then
    echo "== async extra: $async_pins"
    rm -rf "$extra"
    "$PYTHON" -m venv "$work/pip"
    # shellcheck disable=SC2086
    "$work/pip/bin/python" -m pip download -q --disable-pip-version-check --only-binary :all: -d "$extra" $async_pins
    printf '#!/bin/sh\n' >"$extra/ready" && chmod +x "$extra/ready"
fi

echo "== build and install"
# A copy, so the build leaves nothing in the checkout.
mkdir "$work/build"
cp -R pyproject.toml MANIFEST.in README.md LICENSE NOTICE src examples tests "$work/build/"
"$tools/bin/python" -m pip wheel -q --disable-pip-version-check --no-deps --no-build-isolation -w "$work/dist" "$work/build"
"$PYTHON" -m venv "$work/env"
"$work/env/bin/python" -m pip install -q --disable-pip-version-check --no-index --no-deps "$work"/dist/heaven_sdk-*.whl
mkdir "$work/app"
cp tests/*.py tests/contract.json tests/go-folder.tar.gz examples/{quickstart,async_quickstart,reconnect}.py "$work/app/"
cd "$work/app"
"$work/env/bin/python" -I -c 'import heaven, sys; sys.exit(not heaven.__file__.startswith(sys.prefix))' ||
    { echo "the installed package is not the one imported"; exit 1; }

echo "== tests against the installed package"
HEAVEN_SDK_INSTALLED=1 "$work/env/bin/python" -B -m unittest discover -v -s .
HEAVEN_SDK_INSTALLED=1 "$work/env/bin/python" -B quickstart_check.py

echo "== the async extra"
"$work/env/bin/python" -m pip install -q --disable-pip-version-check --no-index --find-links "$extra" "$(echo "$work"/dist/heaven_sdk-*.whl)[async]"
HEAVEN_SDK_INSTALLED=1 HEAVEN_SDK_ASYNC=1 "$work/env/bin/python" -B -m unittest -v test_async
HEAVEN_SDK_INSTALLED=1 HEAVEN_SDK_ASYNC=1 "$work/env/bin/python" -B quickstart_check.py

echo "== type checks of the README's first example and the examples"
# The first python block of the README.
awk '/^```python$/ { on = 1; next } /^```$/ && on { exit } on' "$OLDPWD/README.md" >readme.py
[[ -s readme.py ]] || { echo "no python example in README.md"; exit 1; }
here=$("$work/env/bin/python" -c 'import sys; print("%d.%d" % sys.version_info[:2])')
for version in $(printf '%s\n' 3.10 "$here" | sort -u); do
    # mypy checks for 3.10 and later only.
    if [[ $version != 3.9 ]]; then
        "$tools/bin/mypy" --strict --no-incremental --python-executable "$work/env/bin/python" --python-version "$version" readme.py quickstart.py async_quickstart.py reconnect.py
    fi
    # Without this it asks PyPI for a newer pyright each time.
    PYRIGHT_PYTHON_IGNORE_WARNINGS=1 "$tools/bin/pyright" --pythonpath "$work/env/bin/python" --pythonversion "$version" readme.py quickstart.py async_quickstart.py reconnect.py
done
