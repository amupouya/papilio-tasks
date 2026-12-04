# Contributing to Papilio Tasks

Pick one capability and agree on the caller, public imports, ownership and acceptance checks before changing its API. Use a GitHub issue for a bug or proposal. Include the package and Python versions, the selected backend, a minimal reproduction, and the expected and observed behavior. Keep credentials and private payloads out of the report. [GitHub contribution guidance](https://docs.github.com/en/get-started/exploring-projects-on-github/contributing-to-open-source)

## Set up the checkout

Create a Python 3.11 or newer virtual environment from the repository root.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade 'pip>=25.1'
python -m pip install --group dev 'papilio-tasks[all,taskiq-dishka]' 'faststream-outbox[asyncpg]>=0.21,<0.22'
```

The test and style commands run against the checkout. For installed-wheel and CLI changes, build a wheel from your current files and test that wheel. Start integration services separately when needed. [Local checks](DEVELOPMENT.md#local-checks)

## Design and code

- Give each library capability a predictable package under its integration. Keep consumer handlers and providers with their application capability. Keep process entry points and resource composition separate.
- Check the installed native APIs before introducing wrappers. Preserve operation signatures, result types, error causes and cancellation. Resolve options and registrations at startup.
- Type authored Python and keep initializers empty or limited to deliberate public exports. Assign intermediate results to meaningful locals.
- Give each runtime ownership of the resources it starts. Bound concurrency and keep invocation-scoped resources out of APP-scoped objects.
- Document a completed capability and its verified example in the same change. Update both public READMEs when installation or supported usage changes.

## Test the observable contract

| Suite | Boundary |
| --- | --- |
| `tests/unit/` | Isolate the capability, mocking external I/O or collaborators when needed. Assert outcomes and only the interactions that form part of the contract. |
| `tests/integration/` | Exercise actual boundaries such as a real broker, actual worker process or real Dishka container. Use the service for delivery, acknowledgement, redelivery and persistence claims. |
| `tests/packaging/` | Check release metadata and install the built wheel in an isolated environment. |

Mirror the capability path under the appropriate suite and include `__init__.py` in test packages. Cover meaningful regressions, failure paths and measured bottlenecks. Run the affected suite or test path as well as the relevant style and type checks. [Pytest good practices](https://docs.pytest.org/en/stable/explanation/goodpractices.html)

## Submit a change

Open a focused pull request that reports the caller-visible change, commands run and any unverified service behavior. Describe compatibility effects on imports, behavior, wire formats or durable records when applicable. Update the changelog for user-facing changes and follow the [development and release guide](DEVELOPMENT.md) for packaging.

Maintainers record approved work in small commits by responsibility and push verified increments to `main`. Package release is a separate approved step.
