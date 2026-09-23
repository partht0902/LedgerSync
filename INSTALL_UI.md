# LedgerSync — Reference 07

## Open the new interface on Windows

1. Stop the previous UI terminal with Ctrl+C. Preserve your database and runtime folders.
2. Open `C:\Users\Parth\bank\LedgerSync-Redesigned`, containing `launch_ui.py` and `web`.
3. Double-click `OPEN_REDESIGNED_UI.cmd`, or run the commands below in PowerShell.

```powershell
cd C:\Users\Parth\bank\LedgerSync-Redesigned
& "C:\Users\Parth\AppData\Local\Python\pythoncore-3.14-64\python.exe" launch_ui.py
```

4. Open **http://localhost:8520/#overview**. Keep the terminal open. The page shows **REFERENCE 07** in the footer, a centered glowing circle and the two-line headline PAYMENT CONTROL. / FULLY ACCOUNTED. Current screenshots: `verification/reference-07`.

Ports 8501 and 8517 belong to earlier interfaces. This version does not use Streamlit or require Node/npm. Preview uses Python's standard library and clearly labelled synthetic data; it does not connect to your database.

## Connect your existing local database

Keep Docker/PostgreSQL and your existing backend processes running. From the same folder:

```powershell
python -m pip install -r requirements-web.txt
$env:DATABASE_URL="postgresql://postgres:postgres@localhost:5433/ledgersync"
& "C:\Users\Parth\AppData\Local\Python\pythoncore-3.14-64\python.exe" launch_ui.py --live
```

Use your actual credentials if different. Stop the preview terminal first. The launcher does not load `.env` automatically. A database failure is shown explicitly; live mode never falls back to demonstration data. Starting the UI does not start Kafka, Spark, Airflow or workers and does not apply schema or reset records.

## What changed

A dedicated HTML/CSS/JavaScript frontend with a local Python API replaces the Streamlit layout as the primary interface. Four screens: transaction register with search/filter/sort/paging and activity view; exception review with acknowledgement; source evidence with persisted revisions; report snapshots with CSV export. Light/dark appearance persists locally. An abstract CSS orbit rotates slowly and responds to scrolling. Pause motion or use your system reduced-motion setting. There are no remote assets, paid libraries or runtime services.

Preview acknowledgements are disabled. Live acknowledgement uses the existing transactional data adapter. Historical rule replay remains disabled because the supplied backend implementation is unfinished. Missing worker heartbeats remain unknown rather than a fabricated healthy status.

## Verification and limits

Seven local HTTP API tests pass: snapshot/assets, evidence, report/CSV, write protection, sanitized failure, path protection/integer fidelity and spreadsheet formula escaping. JavaScript syntax validation passes. Eclipse 06 also passed a Node DOM-stub smoke check for all four view renderers, search, preview write-disabled controls, theme, motion and error display. This release was not visually inspected in a browser; earlier Studio 04 browser checks are historical. This is not a new certification of your live PostgreSQL/Kafka/Airflow pipeline. Native Windows browser launch requires your local machine.

The snapshot loads up to 10,000 operations, 10,000 cases and 500 reports. Filters operate on that loaded scope. Currency amounts remain in their original currency and use the project's two-decimal minor-unit convention. The local server binds to loopback only; it is a local operator workspace, not an internet deployment.

```powershell
python -m unittest discover -s tests -p test_web_api.py -q
```

The older Streamlit sources are retained for reference. `web-preview.cjs` and `package.json` are development-only browser QA tooling, not part of the Python launch path. Older static Workspace 03 previews are omitted.

