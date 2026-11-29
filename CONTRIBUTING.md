# Contributing to Data Quality Framework

Thank you for your interest in contributing to the Data Quality Framework! This document provides guidelines and information for contributors.

## Code of Conduct

By participating in this project, you agree to abide by our [Code of Conduct](CODE_OF_CONDUCT.md).

## How to Contribute

### Reporting Bugs

Before creating a bug report, please check existing issues to avoid duplicates. When creating a bug report, include:

- A clear, descriptive title
- Steps to reproduce the issue
- Expected behavior vs actual behavior
- Your environment (Python version, Spark version, OS)
- Relevant logs or error messages
- Sample configuration if applicable

### Suggesting Features

Feature requests are welcome! Please provide:

- A clear description of the feature
- The problem it solves or use case it enables
- Any implementation ideas you have
- Whether you'd be willing to help implement it

### Pull Requests

1. **Fork the repository** and create your branch from `main`
2. **Install development dependencies**:
   ```bash
   poetry install --with dev -E spark -E deequ
   ```
3. **Make your changes** following the coding standards below
4. **Add tests** for any new functionality
5. **Run the test suite**:
   ```bash
   poetry run pytest dq/tests/ -v
   ```
6. **Run linting**:
   ```bash
   poetry run black dq/
   poetry run flake8 dq/
   ```
7. **Update documentation** if needed
8. **Submit your pull request**

## Development Setup

### Prerequisites

- Python 3.12 or 3.13
- Poetry (for dependency management)
- Java 11+ (for Spark/Deequ)
- Git

---

### macOS

```bash
# Install Homebrew (if not installed)
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Install Java 11, Python, and Poetry
brew install openjdk@11 python@3.12 poetry

# Set JAVA_HOME
echo 'export JAVA_HOME=$(/usr/libexec/java_home -v 11)' >> ~/.zshrc
source ~/.zshrc

# Verify
java -version   # should show 11.x
python3 --version
poetry --version
```

### Ubuntu / Debian

```bash
# Install Java 11 and Python
sudo apt update
sudo apt install -y openjdk-11-jdk python3 python3-pip python3-venv curl

# Install Poetry
curl -sSL https://install.python-poetry.org | python3 -

# Add Poetry to PATH
echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc
source ~/.bashrc

# Set JAVA_HOME
echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64' >> ~/.bashrc
source ~/.bashrc

# Verify
java -version
python3 --version
poetry --version
```

### Windows (WSL2 recommended)

```powershell
# 1. Install WSL2 (run in PowerShell as Administrator)
wsl --install -d Ubuntu

# 2. Inside WSL2 Ubuntu, follow the Ubuntu instructions above.
```

If you prefer native Windows (without WSL2):

```powershell
# Install Chocolatey (run in PowerShell as Administrator)
Set-ExecutionPolicy Bypass -Scope Process -Force
[System.Net.ServicePointManager]::SecurityProtocol = [System.Net.ServicePointManager]::SecurityProtocol -bor 3072
iex ((New-Object System.Net.WebClient).DownloadString('https://community.chocolatey.org/install.ps1'))

# Install Java 11 and Python
choco install temurin11 python312 -y

# Install Poetry
(Invoke-WebRequest -Uri https://install.python-poetry.org -UseBasicParsing).Content | python -

# Set JAVA_HOME (adjust path if different)
[System.Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Eclipse Adoptium\jdk-11", "User")

# Restart your terminal, then verify
java -version
python --version
poetry --version
```

---

### Clone and Install

```bash
# Clone your fork
git clone https://github.com/YOUR_USERNAME/dq-kernel.git
cd dq-kernel

# Install every dependency, as the CI lanes do (core + dev + every extra with
# tests; Poetry skips the `dqx` extra on Python 3.13, where it has no wheel)
poetry install --with dev \
  -E spark -E deequ -E aws -E databricks -E greatexpectations -E dqx \
  -E sqlalchemy -E arrow

# Download the JARs the Spark test fixture loads, as CI does
mkdir -p lib
curl -L -o lib/deequ-2.0.21-spark-3.5.jar \
  https://repo1.maven.org/maven2/com/amazon/deequ/deequ/2.0.21-spark-3.5/deequ-2.0.21-spark-3.5.jar
curl -L -o lib/dqdl-1.0.0.jar \
  https://repo1.maven.org/maven2/software/amazon/glue/dqdl/1.0.0/dqdl-1.0.0.jar
```

---

### VSCode Setup

Install [Visual Studio Code](https://code.visualstudio.com/) and the following extensions:

| Extension | ID | Purpose |
|-----------|----|---------|
| Python | `ms-python.python` | Python language support |
| Pylance | `ms-python.vscode-pylance` | Type checking and IntelliSense |
| Black Formatter | `ms-python.black-formatter` | Code formatting |
| Flake8 | `ms-python.flake8` | Linting |
| Python Test Explorer | `littlefoxteam.vscode-python-test-adapter` | Test discovery and runner |

Create a workspace settings file at `.vscode/settings.json`:

```json
{
  "python.defaultInterpreterPath": "${workspaceFolder}/.venv/bin/python",
  "python.testing.pytestEnabled": true,
  "python.testing.pytestArgs": ["dq/tests/", "-v"],
  "editor.formatOnSave": true,
  "[python]": {
    "editor.defaultFormatter": "ms-python.black-formatter"
  },
  "black-formatter.args": ["--line-length", "88"],
  "flake8.args": ["--max-line-length", "88", "--extend-ignore", "E203,W503"],
  "python.analysis.typeCheckingMode": "basic",
  "python.envFile": "${workspaceFolder}/.env",
  "files.exclude": {
    "**/__pycache__": true,
    "**/.pytest_cache": true,
    "spark-warehouse": true
  }
}
```

Create a `.env` file in the project root for Spark/Deequ tests:

```
SPARK_VERSION=3.5
JAVA_HOME=/path/to/java-11
```

Create a `.vscode/launch.json` for debugging:

```json
{
  "version": "0.2.0",
  "configurations": [
    {
      "name": "Run DQ Framework",
      "type": "debugpy",
      "request": "launch",
      "module": "dq.cli",
      "args": ["file://examples/sample_config.conf"],
      "env": {"SPARK_VERSION": "3.5"}
    },
    {
      "name": "Run Current Test File",
      "type": "debugpy",
      "request": "launch",
      "module": "pytest",
      "args": ["${file}", "-v", "-s"],
      "env": {"SPARK_VERSION": "3.5"}
    }
  ]
}
```

---

### Running Tests

```bash
# Run all tests
poetry run pytest dq/tests/ -v

# Run specific test file
poetry run pytest dq/tests/test_framework.py -v

# Run tests by marker
poetry run pytest -m unit
poetry run pytest -m spark

# Run tests with coverage
poetry run pytest dq/tests/ --cov=dq --cov-report=html
```

## Coding Standards

### Python Style

- Follow [PEP 8](https://pep8.org/)
- Use [Black](https://black.readthedocs.io/en/stable/) for code formatting (line length: 88)
- Use type hints for function signatures
- Write docstrings for public classes and methods (Google style)

### Code Example

```python
from typing import List, Dict, Optional

def process_checks(
    checks: List[Dict],
    dataframe: "DataFrame",
    strict: bool = True
) -> List[Dict[str, Any]]:
    """Process a list of data quality checks.

    Args:
        checks: List of check configurations.
        dataframe: Spark DataFrame to validate.
        strict: If True, raise on first failure.

    Returns:
        List of check results with success status.

    Raises:
        ValidationError: If strict mode and a check fails.
    """
    results = []
    # Implementation
    return results
```

### Commit Messages

- Use clear, descriptive commit messages
- Start with a verb in imperative mood (Add, Fix, Update, Remove)
- Keep the first line under 72 characters
- Reference issues when applicable

Examples:
```
Add support for custom constraint engines
Fix null handling in schema validation
Update documentation for CLI usage
Remove deprecated configuration options (#123)
```

## Adding a New Engine

To add a new validation engine:

1. Create a new directory under `dq/engine/`:
   ```
   dq/engine/myengine/
   ├── __init__.py
   └── myengine_engine.py
   ```

2. Implement the engine class:
   ```python
   from dq.engine.dq_engine import DQEngine

   class MyengineEngine(DQEngine):
       def apply(self, dataframe, repository=None):
           results = []
           for check in self._config.get("checks", []):
               # Implement validation logic
               results.append({
                   "check": check.get("constraint_name"),
                   "success": True,
                   "details": {}
               })
           return results
   ```

3. Add tests in `dq/tests/test_myengine.py`

4. Update documentation

## Adding Custom Constraints

Business-rule constraints can be added to the BusinessrulesEngine in `dq/engine/businessrules/businessrules_engine.py`. Follow the pattern of existing constraints:

1. Add the constraint class/function
2. Register it in the constraint dispatcher
3. Add tests
4. Document the constraint and its configuration options

## Releasing

A release is made by one workflow, `.github/workflows/release.yml`, from a tag, and it publishes
nothing it has not verified. What it does, and what each step proves, is under "Releases and
verifying them" in `docs/index.adoc`; the decisions and the measurements behind it are in
`docs/specs/SPEC-003-release-signing-sbom.adoc`.

Everything a release contains reaches `main` by pull request first. Then:

1. One pull request names the version: `version` in `pyproject.toml`, and the changelog's
   `Unreleased` section under a heading of its own.
2. Tag the commit that pull request leaves on `main`, and push the tag:

   ```bash
   git tag -a v0.4.0 -m "v0.4.0"
   git push origin v0.4.0
   ```

   The tag must be `v<version>` of the files. Another name publishes nothing: the workflow's
   check refuses it before anything leaves the build.
3. Read the run the tag starts. Its jobs are, in order: `tools`, `build`, `publish-pypi`,
   `verify-pypi`, `github-release`, `verify-release`. The release exists when `verify-release`
   is green.
4. A version is published once. A run that fails after `publish-pypi` is rerun for the jobs
   that failed (`gh run rerun <id> --failed`); the tag is never moved.

The workflow also runs without publishing when it changes, or what it reads, and once a week,
so that a release is never the first run since something under it moved. Its tools are pinned
in `requirements/release.in` and compiled into `requirements/release.txt`:

```bash
uv pip compile --universal --python-version 3.12 --generate-hashes \
    --output-file=requirements/release.txt requirements/release.in
```

Dependabot proposes the bumps. The wheel a release ships is built by the `poetry-core` the file
pins, the one CI's Poetry requires, and is reproducible from the tag.

Once a month, on the first, the `Lock refresh` workflow resolves `poetry.lock` again and opens one
pull request with what moved (`scripts/refresh_lock.py`). Dependabot asks for a direct dependency;
this asks for the rest of the lock. Its checks wait for you: a pull request that a workflow opens
with its own token gets its runs in an approval-required state, so someone with write access starts
them with *Approve workflows to run* on the pull request. Merge it when `build` is green, as any
other. The workflow can also be started by hand, from *Actions*.

## Questions?

If you have questions, feel free to:

- Open a GitHub issue with the "question" label
- Check existing documentation and issues

Thank you for contributing!
