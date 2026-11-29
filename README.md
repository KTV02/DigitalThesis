# Unified Health Analytics Framework  
### Master’s Thesis – Digital Repository

This repository contains the complete digital version of my Master’s thesis in Medical Informatics as well as the full codebase of the **Unified Health Analytics Framework** developed as part of the project.

---

##  Thesis

**Title:** Integrating Smart Ring Biometrics with Digital Questionnaires for Enhanced Health Insights
The thesis investigates how heterogeneous consumer wearable data (e.g., heart rate, HRV, SpO₂, sleep metrics) can be harmonized, processed, and aligned with standardized health questionnaires such as:

- PSQI (sleep quality, weekly)
- WHO-5 (well-being, biweekly)
- MFI-20 (fatigue, monthly)
- PSS-10 (perceived stress, monthly)
- SF-36 (health status, monthly)

The work focuses on:

- Cross-device data harmonization  
- Reproducible metric computation  
- Window-based biometric–questionnaire alignment  
- Coverage and stability diagnostics  
- Transparent stress and recovery index modeling  
- Free-living validation under real-world conditions  

The thesis PDF is available in this repository: [MasterThesisKremp.pdf](MasterThesisKremp.pdf).

### Key results

- Six participants wore smart rings from several manufacturers during a 91-day study period and answered the questionnaires above.
- The median data coverage across all biometrics and devices was 77.2 %.
- A calibration protocol against a gold-standard reference showed close heart-rate agreement at rest, but systematic underestimation and higher variance during movement, already during slow walking.

---

##  Unified Health Analytics Framework

The accompanying framework implements the complete analytical pipeline, including:

- Parsing of Apple HealthKit exports and other device data
- Standardized CSV-based data model
- Biometric metric extraction (sleep, HRV, stress proxies, activity)
- Alignment of biosignals with questionnaire windows
- Data quality diagnostics (coverage & stability)
- Visualization modules
- Modular and reproducible analysis workflows

The framework was designed with a focus on:

- Transparency  
- Reproducibility  
- Device-agnostic processing  
- Clear separation of ETL, metrics, and interpretation layers  

---

##  Running the framework

Requirements: Docker with Docker Compose. The MATLAB service needs a MATLAB license, configured through `MWI_LICENSE_FILE`, `MATLAB_LICENSE_FILE` or `MLM_LICENSE_FILE` (see `docker-compose.yml`).

```bash
docker compose up --build
```

| Service | Address | Purpose |
|---|---|---|
| Web interface | http://localhost:8080 | React and TypeScript frontend |
| Backend API | http://localhost:8000 | Flask backend for parsing, metrics and analyses |
| MATLAB service | http://localhost:9100 | Browser access to the MATLAB container |

Runtime data is written to `./runtime/`.

### Repository structure

| Path | Content |
|---|---|
| `backend/` | Flask API, parsers for Apple Health, Google and Blaupunkt exports, metric computation, interpolation and the integrated analysis models |
| `frontend/` | Web interface for uploads, project configuration, questionnaires, data exploration and results |
| `matlab/` | Container for the MATLAB-based MoodML index calculation |
| `docs/` | Project summary |

### Third-party components

The framework integrates published methods. Their code and models remain under the terms of their authors:

- Anomaly detection scripts for wearable data by Gireesh K. Bogu (Stanford University), including LAAD (Bogu & Snyder, 2021): `backend/laad_covid19.py`, `backend/rhrad_offline.py`, `backend/hrosad_offline.py`
- MoodML (D. Lim et al., 2024): the pretrained XGBoost models `backend/XGBoost_*.pkl` and the compiled MATLAB function `backend/mnsd.p`
- The FIPS R package for biomathematical fatigue models (Wilson et al., 2020), used by `backend/fips_run.R`

---

## Screenshots

The application screens below were captured with synthetic demo data for one participant over 35 days.

The MoodML index calculation requires the MATLAB service (license needed) and is not shown here.

![Import an Apple Health export for the demo participant and select it for harmonization.](docs/screenshots/wearable-data-upload.png)

Import an Apple Health export for the demo participant and select it for harmonization.

![Compare synthetic PSQI responses with sleep measurements.](docs/screenshots/sleep-questionnaire.png)

Compare synthetic PSQI responses with sleep measurements.

![Explore the heart-rate time series in the Data Explorer.](docs/screenshots/heart-rate-time-series.png)

Explore the heart-rate time series in the Data Explorer.

![Review the calculated sleep metrics in the Results Explorer.](docs/screenshots/sleep-metrics-results.png)

Review the calculated sleep metrics in the Results Explorer.

##  Research Context

The project evaluates whether consumer smart rings can provide meaningful, interpretable physiological signals when analyzed in conjunction with validated psychological and health questionnaires under non-laboratory conditions.

The goal is not to replace clinical diagnostics, but to establish a transparent analytical foundation for future digital health research.

---

## License

This repository is provided for academic and research purposes.

## Frontend checks

GitHub Actions installs dependencies from the lockfile on Node 24, type-checks and builds the React frontend, then verifies that the built HTML, JavaScript and CSS are served over HTTP. The checks run on pull requests and pushes to `main` with no backend, research data, model artifacts or MATLAB license. Use the Compose instructions above to run the full application.

```bash
cd frontend
npm ci
npm run build
npm run test:smoke
```
