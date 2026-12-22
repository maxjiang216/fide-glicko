# FIDE Glicko Rating System

Glicko-2 ratings for chess players, computed from official FIDE tournament results.

## Overview

FIDE publishes Elo ratings. This project collects the results of FIDE-rated tournaments and uses them to estimate player skill with Glicko-2, which also tracks how uncertain each rating is, with the aim of predicting results better than Elo does.

- **Scraping pipeline (Python):** collects tournaments, details and games into Parquet files on S3. It runs locally or on AWS (Lambda + Step Functions).
- **Rating engine (Rust):** in development on a separate branch.

Scraped data is not part of this repository.

## Project Structure

- **`src/scraper/`**: Scraping and parsing code ([README](src/scraper/README.md))
- **`handlers/`**: AWS Lambda entry points ([README](handlers/README.md))
- **`scripts/`**: Pipeline, backfill and maintenance scripts ([README](scripts/README.md))
- **`infra/`**: Step Function, IAM policies and systemd units ([README](infra/README.md))
- **`tests/`**: Offline and online tests ([README](tests/README.md))
- **`docs/`**: [Pipeline design](docs/pipeline-design.md) and [run log](docs/run-log.md)
- **`exploratory/`**: Prototypes and one-off analysis
- **`data/`**: Local output (not in git)

## Installation

We use `uv` for fast Python dependency management:

```bash
# Install uv (if not already installed)
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install dependencies
uv sync

# Or use uv to run scripts directly
uv run src/scraper/get_federations.py
```

Alternatively, use standard pip:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -e .
```

## Usage

### Web Scraping

The project includes Python scripts for scraping tournament data from the FIDE website. For detailed documentation on all scraping scripts, command-line options, and usage examples, see:

**[src/scraper/README.md](src/scraper/README.md)**

**Quick Start:**

1. **Get federations list:**
   ```bash
   uv run src/scraper/get_federations.py
   ```

2. **Get player list** (FIDE Combined Rating List: id, name, fed, title, etc.):
   ```bash
   uv run src/scraper/get_player_list.py
   ```

3. **Get tournament IDs for a month:**
   ```bash
   uv run src/scraper/get_tournaments.py --year 2025 --month 12
   ```

4. **Get detailed tournament information:**
   ```bash
   uv run src/scraper/get_tournament_details.py --year 2025 --month 12
   ```

5. **Get tournament reports (games) — run after details:**
   ```bash
   uv run src/scraper/get_tournament_reports.py --year 2025 --month 12
   ```
   The reports scraper reads tournament codes from the details output and extracts game results.

**Full pipeline (all steps + validation):**
   ```bash
   uv run scripts/run_full_pipeline.py --year 2025 --month 12
   ```
   See [scripts/README.md](scripts/README.md) for details.

### AWS Step Function (deployed pipeline)

When deployed to AWS, the pipeline runs as a Step Function. To start a production run for a given month:

```bash
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:REGION:ACCOUNT:stateMachine:fide-glicko-pipeline \
  --name "run-$(date +%Y%m%d-%H%M%S)" \
  --input '{"year": 2025, "month": 3, "run_type": "prod"}'
```

For prod, `run_name` is derived as `YYYY-MM`; no need to pass it. See [infra/step-function/README.md](infra/step-function/README.md) for full options and [infra/README.md](infra/README.md) for deploy and S3 layout.

The scraper outputs data in efficient Parquet format with JSON samples for quick inspection. See the [scraper README](src/scraper/README.md) for complete documentation.

## Testing

Run unit tests (offline, no network):

```bash
uv run pytest -m "not online"
```

Run all tests including online endpoint checks:

```bash
uv run pytest -m online
```

See [tests/README.md](tests/README.md) for detailed documentation on running tests and what they cover.

## License

MIT License

## Contributing

Contributions are welcome! Feel free to contribute however you like—see [CONTRIBUTING.md](CONTRIBUTING.md) for more details. Reach out to me via [email](mailto:maxjiang216@gmail.com) if you have any questions.
