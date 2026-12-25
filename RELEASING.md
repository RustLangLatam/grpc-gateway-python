# Releasing

Pushing a tag `vX.Y.Z` builds the sdist and wheel and publishes them to PyPI
(`.github/workflows/release.yml`). The tag must match `version` in `pyproject.toml`, or the
workflow stops before building.

## One-time setup

PyPI trusted publishing lets the workflow publish without any stored token:

1. Sign in to [pypi.org](https://pypi.org) with the account that will own the project.
2. Under **Your projects → Publishing**, add a *pending publisher*:
   - PyPI project name: `grpc-gateway-python`
   - Owner: `RustLangLatam`, repository: `grpc-gateway-python`
   - Workflow name: `release.yml`, environment: `pypi`
3. In the GitHub repository, **Settings → Environments → New environment** named `pypi`.
   Adding yourself as a required reviewer makes each release wait for your approval.

## Each release

```bash
# 1. set version = "X.Y.Z" in pyproject.toml and src/grpc_gateway/__init__.py,
#    and move the CHANGELOG entries under a "## [X.Y.Z] - date" heading
git commit -am "chore: release X.Y.Z"
git tag vX.Y.Z
git push origin main vX.Y.Z
```

## Checking a release locally

```bash
python -m build && python -m twine check dist/*
pip install dist/grpc_gateway_python-X.Y.Z-py3-none-any.whl
```
