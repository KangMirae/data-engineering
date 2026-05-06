# Monitoring (Prometheus + Grafana)

## Why two scrape targets for the pipeline?

Prometheus (in Docker) scrapes **both**:

| Target | When it is UP |
|--------|----------------|
| `pipeline:8001` | The `pipeline` **container** from this repo’s `docker-compose.yml` is running and exposes `/metrics`. |
| `host.docker.internal:8001` | The pipeline runs on the **host** (`uv run python -m pipeline.main`) and listens on `127.0.0.1:8001` on your machine. |

In a normal setup **one is UP and the other is DOWN** — that is expected, not a misconfiguration.

## Useful URLs (local defaults)

Replace host/port if you changed them.

### Prometheus (9090)

- **Targets (scrape health):**  
  `http://localhost:9090/targets`  
  Open the job **hr-pro-pipeline** and check each endpoint (green = OK).

- **Query / Graph (Prometheus 2.x UI):**  
  `http://localhost:9090/query`

  Example queries (paste in the query box, then **Execute**):

  ```promql
  up{job="hr-pro-pipeline"}
  ```

  ```promql
  sum(rate(messages_processed_total[5m]))
  ```

  ```promql
  sum(rate(identity_resolution_success_total[5m]))
  ```

- **Raw metrics from the pipeline process (browser):**  
  `http://localhost:8001/metrics`  
  (Only works while the pipeline process is running and bound to that port.)

### Grafana (3000)

- **Login:** `http://localhost:3000` — default in this repo’s Compose: `admin` / `admin`.
- **Dashboard:** **Dashboards → Browse → “HR Insights — Pipeline”**  
  The first row shows **UP** per scrape instance (`pipeline:8001` vs `host.docker.internal:8001`).

## Files

| File | Role |
|------|------|
| `prometheus.yml` | Scrape jobs (self + pipeline). |
| `grafana/provisioning/` | Datasource + dashboard provider. |
| `grafana/dashboards/hr-pipeline-overview.json` | Bundled dashboard. |

If you change `METRICS_PORT`, update **both** `prometheus.yml` targets and `docker-compose.yml` `ports` / `METRICS_PORT` for the pipeline service.
