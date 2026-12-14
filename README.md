# Nokia SR OS to Kafka Streaming Telemetry Lab

This Containerlab topology streams operational state and counters from two Nokia SR OS (`srsim:26.10.R1`) routers into Apache Kafka using gNMIc, and exposes the resulting topics in Kafbat Kafka UI and a terminal consumer.

---

## 1. Overview and How It Works

### Data Pipeline

1. **Nokia SR-SIM (`sros1`, `sros2`)**: Two `sr-1` routers running `srsim:26.10.R1`, interconnected via port `1/1/c1/1` (`10.12.0.0/31`) with an eBGP session (`AS 65001` to `AS 65002`) exchanging system loopback routes (`10.0.0.1/32` and `10.0.0.2/32`). Containerlab automatically provisions the default SR-1 card/MDAs and enables gNMI on port `57400`.
2. **gNMIc (`gnmic`)**: Connects via gNMI dial-in to `sros1:57400` and `sros2:57400` using `json_ietf` encoding, subscribes to native SR OS `/state/...` YANG paths, formats updates as gNMIc `event` JSON, trims path prefixes on value keys, and routes each subscription to a dedicated Kafka topic.
3. **Apache Kafka (`kafka`)**: Single-node Kafka 4.4.0 broker running in KRaft mode (no ZooKeeper). Accepts producer traffic internally on `kafka:29092` and exposes an external listener on `localhost:9092`.
4. **Consumers (`kafka-ui` and CLI)**:
   - **Kafbat Kafka UI (`kafka-ui`)** connects to `kafka:29092` and serves a web interface at `http://localhost:8080`.
   - **Terminal consumer (`scripts/consume.sh` / `make consume`)** wraps `kafka-console-consumer.sh` inside the `kafka` container to stream JSON messages to stdout.

### Architecture

![Lab Topology](images/topology.png)

*Topology diagram ([`images/topology.svg`](images/topology.svg)). Interactive graph layout and product icons for the VS Code Containerlab TopoViewer extension are defined in [`sros-kafka.clab.yml.annotations.json`](sros-kafka.clab.yml.annotations.json) and `.clab-icons/`.*

### Components and Container Images

All nodes attach to the `sros-kafka-mgmt` management network (`172.30.30.0/24`). The topology sets `prefix: ""`, so Docker container names match the node names directly.

| Node | Role | Image | Management IP | Exposed Host Ports |
| :--- | :--- | :--- | :--- | :--- |
| `sros1` | Nokia SR-1 router (`AS 65001`, loopback `10.0.0.1/32`) | `srsim:26.10.R1` | `172.30.30.11` | None (SSH/gNMI via management IP) |
| `sros2` | Nokia SR-1 router (`AS 65002`, loopback `10.0.0.2/32`) | `srsim:26.10.R1` | `172.30.30.12` | None (SSH/gNMI via management IP) |
| `kafka` | Single-node Apache Kafka broker (KRaft mode) | `apache/kafka:4.4.0` | `172.30.30.20` | `9092/tcp` |
| `kafka-ui` | Web UI for inspecting cluster `sros-telemetry` | `ghcr.io/kafbat/kafka-ui:v1.5.1` | `172.30.30.21` | `8080/tcp` |
| `gnmic` | gNMI telemetry collector and Kafka producer | `ghcr.io/openconfig/gnmic:0.50.0` | `172.30.30.22` | None |

### Prerequisites

- **Docker** with permissions to run containers.
- **Containerlab** (`containerlab` CLI installed; `make up` and `make down` invoke it with `sudo`).
- **GNU Make** (`make help` lists all lab targets).
- **Nokia SR-SIM container image**: `srsim:26.10.R1` loaded in the local Docker image store.
- **SR-SIM license file**: Placed at `~/licenses/srsim26.lic`.
  - `sros-kafka.clab.yml` references `~/licenses/srsim26.lic` directly so the license stays outside the repository directory. `.gitignore` also excludes `*.lic` and `clab-*/` to prevent committing license files or Containerlab runtime state.
- **Optional**: `jq` on the host for formatted JSON output in `scripts/consume.sh` (the script falls back to raw output if `jq` is not installed).

### Telemetry Subscriptions and Kafka Topic Mapping

`configs/gnmic/gnmic.yml` defines four subscriptions against both `sros1` and `sros2` and routes each subscription to a dedicated Kafka topic using `event-allow` processors:

| Subscription | SR OS YANG Path | Mode / Interval | Kafka Topic |
| :--- | :--- | :--- | :--- |
| `port-state` | `/state/port[port-id=1/1/c1/1]/oper-state` | `on-change` | `sros.port-state` |
| `port-stats` | `/state/port[port-id=1/1/c1/1]/statistics` | `sample` / `5s` | `sros.port-stats` |
| `bgp-state` | `/state/router[router-name=Base]/bgp/neighbor[ip-address=*]/statistics/session-state`<br>`/state/router[router-name=Base]/bgp/neighbor[ip-address=*]/statistics/family-prefix/ipv4` | `sample` / `5s` | `sros.bgp-state` |
| `system-health` | `/state/system/cpu[sample-period=1]/system/cpu-usage`<br>`/state/system/memory-pools/summary` | `sample` / `10s` | `sros.system-health` |

To look up additional SR OS operational YANG paths (`/state/...`) to add to `configs/gnmic/gnmic.yml`, browse the [Nokia SR OS 26.10.R1 YANG Browser](https://yangbrowser.nokia.com/sros/26.10.R1).

---

## 2. Deployment, Testing, and Verification Walkthrough

### Step 1: Load the SR-SIM Image and License

Because Nokia SR-SIM is licensed software, it is not pulled from a public container registry. Load the downloaded `.tar.xz` image archive into Docker, check the loaded repository/tag (Nokia SR-SIM archives typically load as `localhost/nokia/srsim:26.10.R1`), and retag it to `srsim:26.10.R1` to match `sros-kafka.clab.yml`:

```bash
docker load -i srsim-26.10.R1.tar.xz
docker images | grep srsim
docker tag localhost/nokia/srsim:26.10.R1 srsim:26.10.R1
```

If `docker load` imported the image under a different repository name, replace `localhost/nokia/srsim:26.10.R1` with the exact `REPOSITORY:TAG` printed by `docker load`.

Copy your SR-SIM license file to `~/licenses/srsim26.lic` (outside the repository directory):

```bash
mkdir -p ~/licenses
cp /path/to/your/srsim-license.lic ~/licenses/srsim26.lic
```

Confirm both the Docker tag and license file are present before deploying:

```bash
docker images srsim:26.10.R1
ls -l ~/licenses/srsim26.lic
```

### Step 2: Deploy the Lab and Check Container Status

Run `make help` at any time to see all available commands. Verify that `~/licenses/srsim26.lic` exists, then deploy the topology:

```bash
make up
```

`make up` checks for `~/licenses/srsim26.lic` and runs `sudo containerlab deploy -t sros-kafka.clab.yml --reconfigure`.

Wait for the SR-SIM nodes and Kafka broker to finish booting (typically 1–2 minutes for SR-SIM initialization), then check node status:

```bash
make status
```

Confirm all five containers (`sros1`, `sros2`, `kafka`, `kafka-ui`, `gnmic`) report a running state with their expected `172.30.30.x` management addresses. `make status` also lists the currently created Kafka topics.

### Step 3: Verify SR OS Interfaces and eBGP Peering

Connect to `sros1` over SSH (default Containerlab `nokia_srsim` credentials: `admin` / `NokiaSros1!`):

```bash
ssh admin@172.30.30.11
```

Run the following MD-CLI operational commands on `sros1`:

```text
show port
show router bgp summary
show router route-table
```

Expected results on `sros1`:
- `show port`: Port `1/1/c1/1` has administrative state `Up` and operational state `Up`.
- `show router bgp summary`: Neighbor `10.12.0.1` (`AS 65002`) in `Established` state with `1` received/active IPv4 route.
- `show router route-table`: Local loopback `10.0.0.1/32` (`Local`), link subnet `10.12.0.0/31` (`Local`), and remote loopback `10.0.0.2/32` learned via `BGP` with next-hop `10.12.0.1`.

### Step 4: Verify gNMIc Collector Logs and Kafka Topics

Follow the `gnmic` container logs (press `Ctrl-C` to exit) to verify active gNMI subscriptions and Kafka producer connections without errors:

```bash
make logs
```

List the Kafka topics and current partition offsets:

```bash
make topics
```

Confirm that all four telemetry topics are present and have non-zero offsets:
- `sros.port-state`
- `sros.port-stats`
- `sros.bgp-state`
- `sros.system-health`

### Step 5: Inspect Telemetry in Kafka UI and the Terminal

#### Web Browser (Kafbat Kafka UI)

Print or open the UI address:

```bash
make ui
```

Open `http://localhost:8080` in a browser:
1. Select cluster **`sros-telemetry`** (status should be `online`).
2. Open **Topics** to view `sros.port-state`, `sros.port-stats`, `sros.bgp-state`, and `sros.system-health`.
3. Select any topic and open the **Messages** tab to inspect incoming JSON payloads.

#### Terminal Consumer

Stream messages from all `sros.*` topics:

```bash
make consume
```

To inspect a single topic or replay from the beginning:

```bash
make consume TOPIC=sros.bgp-state FLAGS="--from-beginning --max-messages 2"
```

Or invoke the script directly:

```bash
./scripts/consume.sh sros.bgp-state --from-beginning --max-messages 2
```

Sample gNMIc `event` JSON payload from `sros.bgp-state`:

```json
{
  "name": "bgp-state",
  "timestamp": 1797265830433049910,
  "tags": {
    "neighbor_ip-address": "10.12.0.0",
    "router_router-name": "Base",
    "source": "sros2",
    "subscription-name": "bgp-state"
  },
  "values": {
    "session-state": "Established"
  }
}
```

Each message contains:
- `name`: Subscription name.
- `timestamp`: Nanosecond UNIX timestamp from the gNMI update.
- `tags`: Metadata including `source` (`sros1` or `sros2`), `subscription-name`, and YANG list keys.
- `values`: Trimmed leaf names and their current values.

### Step 6: Test State-Change Propagation

Open a terminal consumer watching the state topics (or all topics via `make consume`):

```bash
make consume
```

In a second terminal, administratively disable port `1/1/c1/1` on `sros1` (runs `gnmic set` inside the `gnmic` container against `/configure/port[port-id=1/1/c1/1]/admin-state`):

```bash
make flap-down
```

Verify in the consumer output (or in Kafka UI under `sros.port-state` and `sros.bgp-state`):
1. `sros.port-state` records `oper-state` changing to `down` for port `1/1/c1/1` (on `sros1`).
2. `sros.bgp-state` records `session-state` transitioning away from `Established` (for example, `Connect` or `Active`) and active/received prefix counts dropping to `0`.

Re-enable port `1/1/c1/1` on `sros1` (sets `/configure/port[port-id=1/1/c1/1]/admin-state` back to `enable` via `gnmic set`):

```bash
make flap-up
```

Verify recovery in the consumer output:
1. `sros.port-state` records `oper-state` returning to `up`.
2. `sros.bgp-state` records `session-state` returning to `Established`, with received/active routes returning to `1` once BGP route advertisement completes (up to ~30s with the default MRAI timer).

### Step 7: Teardown

Destroy the Containerlab topology and remove generated runtime directories:

```bash
make down
```

---

## References

- [Nokia SR OS 26.10.R1 YANG Browser](https://yangbrowser.nokia.com/sros/26.10.R1) — Interactive reference for SR OS 26.10.R1 configuration and `/state/...` operational YANG paths.
- [srl-labs/srl-sros-telemetry-lab](https://github.com/srl-labs/srl-sros-telemetry-lab) — Reference lab from which the SR OS native YANG telemetry subscription structure was adapted.
