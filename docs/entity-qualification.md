# OA-UI entity references · 18 December 2026

The public parser contract lives in [USAGE](USAGE.md#host-references-in-oa-ui).
The JavaScript reader is `@openagent/response-ui` 0.2.0. The Python change is
confined to `packages/runtime/src/openagent_core/responses.py`. No new dependencies,
storage schema or default model vocabulary are required.

## Local candidates

The two compatibility builds carry the same upstream change on different
released runtime baselines. Both start with the identical Git blob
`7c888cbe2b9695e0dfc2655087f1d5501ce0702f` for the parser. Build these packages
within the upstream repository only. Each consumer installs a complete versioned
wheel. These builds are local candidates, without a public release or attestation.

| Base tag | Candidate | SHA-256 of wheel |
| --- | --- | --- |
| v1.2.0-beta.8 | 1.2.0b8+entities.1 | `395359950fe8c3bc2c8b13031c979bd6b6289e421378bda38bb0c48d5ee55c5c` |
| v1.2.0-beta.10 | 1.2.0b10+entities.1 | `341db383fd7ebb43a128d88a5d37860476dc2a89765c0d204cad66f5ba87642b` |

To reproduce from the revision containing this note, export the tagged runtime
into an empty directory, backport the parser and update package and self-extra
versions. Setuptools 84.0.0 produced the wheels above. Use the tag commit time
for reproducible ZIP timestamps. For example, from the repository root run the
following for each value of `n`.

```sh
set -eu
n=8
base="v1.2.0-beta.$n"
src=packages/runtime/src/openagent_core
test "$(git rev-parse "$base:$src/responses.py")" = 7c888cbe2b9695e0dfc2655087f1d5501ce0702f
dest=$(mktemp -d)
git archive "$base" packages/runtime/src pyproject.toml README.md LICENSE | tar -xf - -C "$dest"
git show "HEAD:$src/responses.py" > "$dest/$src/responses.py"
python3 - "$dest" "$src" "1.2.0b$n" <<'PY'
from pathlib import Path
import sys
dest, src, version = sys.argv[1:]
for file in ("pyproject.toml", f"{src}/__init__.py"):
    path = Path(dest, file)
    path.write_text(path.read_text().replace(version, version + "+entities.1"))
PY
SOURCE_DATE_EPOCH=$(git log -1 --format=%ct "$base") uv build --wheel --out-dir "$dest/dist" "$dest"
shasum -a 256 "$dest"/dist/*.whl
```

## Verification

Run the public response UI, replay and attachment suites against the runtime.
Run `npm test` in `sdk/response-ui` with Chromium available. Check that the
reader permits a valid list reference, rejects malformed or overlong values,
strips conflicting item actions and can remove references during replay.
Requests to open an entity are always resolved by the authenticated host.
