# Test taxonomy

[English](./test-taxonomy.md) | [中文](../zh-CN/deploy/test-taxonomy.md)

Canonical classification for open-ledger verification. Matrix details and scripts: [failure-tests.md](./failure-tests.md). Latest run notes: [results-20261203.md](./results-20261203.md).

## Layers

| Layer | Traffic | Where |
|---|---|---|
| **Host** | No | Dev machine (`cargo`, local `--smoke`) |
| **Cluster** | **Always** continuous Go append+read before inject | Colima k3s `open-ledger`, default `E=3,Qw=3,Qa=2` |

## Cluster pillars

| Pillar | Question | ID prefix |
|---|---|---|
| **Fault** | Inject process/network damage; liveness + durability signals | `F*`, `C*` |
| **Availability** | Under load, service stays usable or restores within bounded blackout | `A*` |
| **Recoverability** | After fault, data/quorum semantics are correct | `R*`, `RC*`, `M3` |
| **Performance** | Throughput / latency under load | `P*` |

```text
Host:     U* unit · S* smoke
Cluster:  Fault(F/C) · Availability(A) · Recoverability(R/RC/M3) · Performance(P)
          └──────────── all under continuous R/W traffic ────────────┘
```

## Host

### Unit `U*` — `cargo test --workspace`

| ID | Focus |
|---|---|
| U01–U04 | Journal replay, torn tail, cookie, delete |
| U05–U06 | Memory gaps / fence-unknown |
| U07–U13 | Client recover / fence / hole / coverage |
| U14–U17 | Ensemble / slow / partition / drop member |
| U18–U21 | In-process AR rereplicate / byte budget resume / E=1 inplace / E=1 skip (default on) |

### Smoke `S*` — host binary

| ID | Step |
|---|---|
| S01 | `--smoke` |
| S02 | `--ready` |
| S03 | Wrong `--bookie-id` open fails |

## Fault `F*` / `C*` (under R/W)

| ID | Inject |
|---|---|
| F01 | Baseline Ready + R/W live |
| F02 | Delete `bookie-0` |
| F03 | Delete last ordinal |
| F04 | Delete two bookies |
| F05 | PVC cookie matches ordinal |
| C06 | Kill bookie during traffic |
| C07 | `tc netem delay` one bookie |
| C12 | Isolate one bookie (`iptables`) |

## Availability `A*` (under R/W)

| ID | Inject |
|---|---|
| A01 | Rolling restart all bookies |
| A02 | SIGTERM drain under load |
| A03 | Kill `Qa-1` concurrent |
| A04 | Kill `Qw` concurrent (heal then R/W) |
| A05 | Delete `oxia-0` |
| A06 | Rapid delete/recreate same bookie ×2 |

Record: traffic blackout seconds, Pod Ready latency, err% during inject.

## Recoverability `R*` / `RC*` / `M3` (under R/W)

| ID | Scenario |
|---|---|
| R01–R06 | Quorum recover integration matrix |
| RC01 | Kill mid-traffic → continue same ledger |
| RC02 | Kill → Recover/fence; other ledger traffic |
| RC03 | After partition heal → read-verify |
| RC04 | Short-grace crash-like kill → readable |
| RC05 / M3 | AR ensemble replace + background traffic |

Bars: Qa data readable after heal; fence stops fork; holes not sealed past; insufficient ensemble → `IN_RECOVERY`.

## Performance `P*`

| ID | Setup |
|---|---|
| P01 | Steady 64B |
| P02 | 4KiB payload |
| P03 | +80ms netem one bookie |
| P04 | Journal/entries batch `5ms/64` vs `0/1` |

Capture append/s, read/s, p50/p99, err%. Baselines (no hard SLO v1).

## ID index

| Prefix | Pillar / layer |
|---|---|
| U | Host unit |
| S | Host smoke |
| F | Fault process |
| C | Fault traffic / net |
| A | Availability |
| R | Recoverability (integration) |
| RC | Recoverability (cluster + traffic) |
| M3 | Recoverability (AutoRecovery) |
| P | Performance |

## Scripts (target)

| Script | IDs |
|---|---|
| `cargo test --workspace` | U* |
| `scripts/k8s-smoke.sh` | S* |
| `scripts/k8s-fault.sh` | F* (+ R/W) |
| `scripts/k8s-traffic-fault.sh` | C06 |
| `scripts/k8s-netem-fault.sh` | C07, C12 |
| `scripts/k8s-recover-fault.sh` | R* (+ R/W) |
| `scripts/k8s-recoverability.sh` | RC* |
| `scripts/k8s-ar-e2e.sh` | M3 (+ R/W) |
| `scripts/k8s-avail-fault.sh` | A* |
| `scripts/k8s-perf.sh` | P* |
| `scripts/lib/k8s-traffic.sh` | Shared R/W helper |
