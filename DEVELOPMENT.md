# Development and releases

## Local checks

Activate the [contributor environment](CONTRIBUTING.md#set-up-the-checkout) and run these commands from the repository root.

```bash
ruff check .
ruff format --check .
pyright
python -m pytest -q tests/unit tests/packaging/test_release_metadata.py
```

To exercise the current CLI from the installed package, build and reinstall the wheel. The build script keeps setuptools metadata in a temporary directory.

```bash
bash scripts/build-distributions.sh
python -m pip install --force-reinstall --no-deps dist/*.whl
```

Use a fresh environment when checking whether an extra installs independently. `scripts/install-test-wheel.sh` installs the wheel from `dist/` and its test dependencies for `PAPILIO_TEST_PROFILE`, the same way as the isolated CI jobs.

The [CI workflow](.github/workflows/ci.yml) builds a wheel from the source distribution and checks the installed wheel outside the checkout on Linux. The base install runs across Python 3.11 through 3.14. Taskiq-only, RabbitMQ without Dishka, FastStream-only and combined profiles run in separate jobs. The combined profile runs on the oldest and newest Python in the matrix.

Run the full local suite with `python -m pytest -q --ignore=tests/packaging/test_installed_package.py`. The installed-wheel suite checks which optional dependencies are present and absent. Run it in a fresh environment with the extra and `PAPILIO_TEST_PROFILE` from the matching CI job.

See [CONTRIBUTING.md](CONTRIBUTING.md#test-the-observable-contract) for mock-based unit tests, real-service integration tests and installed-wheel checks.

The Taskiq-only installation job runs the InMemory suite from the built wheel. Service jobs exercise RabbitMQ, Redis, NATS and Kafka with their own installation extras. For local checks, set `PAPILIO_TEST_RABBITMQ_URL`, `PAPILIO_TEST_REDIS_URL`, `PAPILIO_TEST_NATS_URL` or `PAPILIO_TEST_KAFKA_SERVERS` for the available services, then run `python -m pytest -q tests/integration/taskiq/brokers`. Start NATS with JetStream enabled.

The Redis topology suite starts disposable Cluster and Sentinel deployments. Set `PAPILIO_TEST_REDIS_TOPOLOGIES=1` with `redis-server` and `redis-cli` on `PATH` to run it locally.

The ZeroMQ installation job uses the `taskiq-zmq` extra and tests the publisher and worker over loopback TCP. Run `python -m pytest -q tests/integration/taskiq/brokers/zmq` to exercise the same paths locally.

The SQS job installs one adapter per matrix entry and runs the wheel against ElasticMQ. With a disposable ElasticMQ endpoint in `PAPILIO_TEST_SQS_URL`, run `python -m pytest -q tests/integration/taskiq/brokers/sqs` to check the installed adapters locally. The tests create Standard and FIFO queues using emulator credentials.

The PostgreSQL job installs the wheel with `taskiq-postgresql` and uses PostgreSQL 17. Set `PAPILIO_TEST_POSTGRESQL_DSN` to a disposable database and run `python -m pytest -q tests/integration/taskiq/brokers/postgresql` to check delayed rows, worker claims and connection cleanup.

The YDB job installs the wheel with `taskiq-ydb` and starts the official local YDB image. Set `PAPILIO_TEST_YDB_ENDPOINT` and, for databases other than `/local`, `PAPILIO_TEST_YDB_DATABASE`. Run `python -m pytest -q tests/integration/taskiq/brokers/ydb` to check routed delivery and consumer resumption.

The Service Bus job installs `taskiq-service-bus` and runs the wheel against AlmostServiceBus. Start a disposable emulator with its AMQP and HTTP admin endpoints. Set `PAPILIO_TEST_SERVICE_BUS_CONNECTION` to its data-plane connection string and `PAPILIO_TEST_SERVICE_BUS_ADMIN` to its HTTP admin URL. Run `python -m pytest -q tests/integration/taskiq/brokers/service_bus` to check queue redelivery, subscription fan-out, scheduled enqueue and settlement. [AlmostServiceBus configuration](https://github.com/gkinsman/AlmostServiceBus#configuration)

The `taskiq-dishka` installation profile verifies execution scopes with a real Dishka container and InMemory. Run `python -m pytest -q tests/integration/taskiq/dependencies/dishka` for context, concurrency and cancellation checks. The RabbitMQ service job also verifies typed publication and worker injection across the broker.

## Versioning

`pyproject.toml` is the package version source. Use Python version syntax and update the badges in both READMEs and the entry in `CHANGELOG.md` in the same change. A development preview uses `MAJOR.MINOR.PATCH.devN`, a release candidate uses `MAJOR.MINOR.PATCHrcN`, and a stable release uses `MAJOR.MINOR.PATCH`. [Python version specifications](https://packaging.python.org/en/latest/specifications/version-specifiers/)

Use a patch for compatible fixes and a minor for compatible additions. During `0.x`, document incompatible changes and increment the minor. After `1.0`, increment the major for incompatible changes. Treat imports, behavior, message formats and durable data as distinct compatibility surfaces.

## Package releases

1. In GitHub, open **Settings → Environments → New environment** for `amupouya/papilio-tasks` and create `pypi`. [Repository environments](https://github.com/amupouya/papilio-tasks/settings/environments)
2. For the first publication, sign in to PyPI and add a pending **GitHub** publisher from your account's publishing page. Enter the PyPI project name `papilio-tasks`, owner `amupouya`, repository `papilio-tasks`, workflow filename `ci.yml`, and environment `pypi`. PyPI issues short-lived credentials to the workflow through OIDC. [PyPI publishing settings](https://pypi.org/manage/account/publishing/) · [PyPI first publication](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
3. Prepare the approved version in `pyproject.toml`, both READMEs and `CHANGELOG.md`. Move the relevant entries from `Unreleased` into the version section and include migration steps for breaking changes. Push the release commit to `main` and verify its CI result. Confirm the matching tag is unused, then create and push it on that verified commit. The tag push runs CI and verifies both distributions and the packaged release notes.
4. After the tag's CI passes, select that tag in **Actions → CI → Run workflow**, enable **publish**, and run the workflow. The CLI equivalent is `gh workflow run ci.yml --ref "$tag" -f publish=true`, where `tag` is the approved version tag. Approve the `pypi` deployment if the environment requests review. The workflow uploads the tested files to PyPI and creates the GitHub release with the same files and release notes. [GitHub CLI dispatch](https://cli.github.com/manual/gh_workflow_run)
5. In a fresh virtual environment, run `python -m pip install 'papilio-tasks[taskiq]'`, `papilio-tasks --version`, and the [Taskiq quickstart](README.md#run-your-first-task-with-taskiq) to verify installation from the public index.

If the GitHub release job fails after PyPI succeeds, rerun the GitHub release job from that workflow run. The same package artifacts are retained for seven days.
