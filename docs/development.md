# Run development checks

Install the dependencies for both workers and the Ruff linter.

```bash
python -m pip install -r requirements.txt -r requirements-telegram.txt ruff
```

Run the unit tests and lint all Python source and tests.

```bash
python -B -m unittest discover -s tests -v
ruff check antiscam.py config.py data_manager.py llm_handler.py screening_handler.py telegram_worker.py telegram_config.py telegram_recording.py telegram_content.py cogs ui utils tests
```

Run the integration checks for both workers.

```bash
python -B tests/e2e/verify_tightening.py --artifact /tmp/antiscam-tightening.json
python -B tests/e2e/verify_telegram.py --artifact /tmp/antiscam-telegram.json
```

The Discord check covers config edits, pagination, federation statistics, and streaming imports. It uses temporary YAML and SQLite files and simulated Discord actions. The Telegram check feeds real Telegram update objects through the application with a local Bot API server and a fake token. Each check writes results and source hashes to its JSON artifact.
