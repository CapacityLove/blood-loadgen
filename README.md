# blood-loadgen

A load generator written in [Blood](https://github.com/anomalyco/blood): the second engine of
[CapacityLab](https://github.com/CapacityLove/capacitylab). It took the place of an engine in Go; the tag `go-engine-last` of that repository keeps it, and the checks here compare with it.

**Experimental.** Blood is pre-alpha, and the TLS, DTLS and SRTP code here has had no outside audit. Use it for load tests
of systems you are allowed to load, not as a TLS library.

## Run it

Linux x86_64 or arm64, or a Mac with Apple silicon. `tools/setup.sh` downloads the pinned Blood 0.0.22 into `.toolchain/` and checks its sum.

```bash
tools/setup.sh
export PATH="$PWD/.toolchain/bin:$PATH"
blood build --release
./loadgen capabilities
```

The scenario comes from the CapacityLab CLI: install it as its README says, then name this engine.

```bash
export CAPACITYLAB_ENGINE_BIN="$PWD/loadgen"
capacitylab-load init LOAD
capacitylab-load local run LOAD --target http://127.0.0.1:8099 --rps 20 --duration 10s --report report.html
```

## What it adds to the engine in Go

- gRPC, GraphQL subscriptions, Socket.IO, MCP, SOAP; Kafka, MQTT and cloud queues; PostgreSQL; raw TCP and UDP
- a debug run of one user with a full journal
- one run over several machines, and a measurement of the generator's own ceiling
- several sign-in schemes, checks by CSS, XPath, JMESPath and JSON Schema, many more load shapes and metrics

`./loadgen capabilities` prints the exact list. A plan that needs something an engine lacks is refused before the load.

## Speed

CPU of one request against the engine in Go, measured in December 2026 on one machine over loopback: about half at a
constant rate with plain HTTP, about a third with a TLS connection for each request. Measure on your own hardware before
you rely on it.

## Layout

| Folder | What is there |
|---|---|
| `src/` | The engine; tests are beside the code in `*_tests.blood` |
| `vendor/` | TLS 1.2, ICE, DTLS, RTP and Opus from [blood-rtc](https://github.com/CapacityLove/blood-rtc) |
| `oracle/` | Comparisons with the engine in Go, OpenSSL and real servers |
| `testdata/`, `plans/` | Expected results and plans |
| `image/` | Static files and an image without dependencies |
| `bench/` | Measurements |

## Tests

```bash
git clone --depth 1 --branch go-engine-last https://github.com/CapacityLove/capacitylab .oracle/edge
blood check
blood test
```

Some comparisons in `oracle/` also need test servers of the CapacityLab service that are not public yet: `oracle/all.sh`
does not run from this repository alone. Many comments are in Russian.

## Licence

[Apache 2.0](LICENSE); parts from other projects are listed in [NOTICE](NOTICE).
