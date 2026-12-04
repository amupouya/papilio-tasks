# Contributing to Papilio Tasks

Pick one capability and agree on the caller, public imports, ownership and acceptance checks before changing its API. Use a GitHub issue for a bug or proposal. Include the package and Python versions, the selected backend, a minimal reproduction, and the expected and observed behavior. Keep credentials and private payloads out of the report. [GitHub contribution guidance](https://docs.github.com/en/get-started/exploring-projects-on-github/contributing-to-open-source)

## Set up the checkout

Run the setup script from the checkout with Python 3.11 or newer and Git, Bash and tar available.

```bash
bash scripts/setup-dev.sh
source .venv/bin/activate
```

The script installs the wheel and development tools in `.venv`. It builds from a temporary copy of the current files, so the checkout stays free of setuptools metadata. To request specific optional dependencies, pass a comma-separated list such as `bash scripts/setup-dev.sh faststream-rabbit`. Start integration services separately when needed. [Local checks](docs/development.md#local-checks)

## Design and code

- Give each library capability a predictable package under its integration. Keep consumer handlers and providers with their application capability. Keep process entry points and resource composition separate.
- Check the installed native APIs before introducing wrappers. Preserve operation signatures, result types, error causes and cancellation. Resolve options and registrations at startup.
- Type authored Python and keep initializers empty or limited to deliberate public exports. Assign intermediate results to meaningful locals.
- Give each runtime ownership of the resources it starts. Bound concurrency and keep invocation-scoped resources out of APP-scoped objects.
- Document a completed capability and its verified example in the same change. Update both public READMEs when installation or supported usage changes. Keep proposals in the design documents.

## Test the observable contract

| Suite | Boundary |
| --- | --- |
| `tests/unit/` | Isolate the capability, mocking external I/O or collaborators when needed. Assert outcomes and only the interactions that form part of the contract. |
| `tests/integration/` | Exercise actual boundaries such as a real broker, actual worker process or real Dishka container. Use the service for delivery, acknowledgement, redelivery and persistence claims. |
| `tests/packaging/` | Check release metadata and install the built wheel in an isolated environment. |

Mirror the capability path under the appropriate suite and include `__init__.py` in test packages. Cover meaningful regressions, failure paths and measured bottlenecks. Run the affected suite or test path as well as the relevant style and type checks. [Pytest good practices](https://docs.pytest.org/en/stable/explanation/goodpractices.html)

## Submit a change

Open a focused pull request that links the tracked task and reports the caller-visible change, commands run and any unverified service behavior. Describe compatibility effects on imports, behavior, wire formats or durable records when applicable. Update the changelog for user-facing changes and follow the [development and release guide](docs/development.md) for packaging.

Maintainers record approved work in small commits by responsibility and push verified increments to `main`. Package release is a separate approved step.
