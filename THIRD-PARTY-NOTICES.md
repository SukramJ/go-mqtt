# Third-party notices

go-mqtt is licensed under the MIT License (see [`LICENSE`](LICENSE)) and has no
dependency besides Go's standard library. Its client was written in
[openccu-loom](https://github.com/SukramJ/openccu-loom), of the same owner, and
moved here. Files with portions of another project name it in their copyright
line; [docs/provenance.md](docs/provenance.md) states the rules.

## Works with portions in this tree

### paho.golang — BSD-3-Clause

paho.golang, Copyright 2024 Contributors to the Eclipse Foundation, BSD-3-Clause
([text](licenses/paho.golang-EDL-1.0.txt)).

- Source: <https://github.com/eclipse-paho/paho.golang>, `packets/properties.go`
  at `1b6b082`. It is offered under the Eclipse Public License 2.0 or the Eclipse
  Distribution License 1.0, a BSD 3-Clause licence; this module uses the latter.
- Portions: short names and the choice of pointer or value for the fields of
  `Properties` in `protocol/properties.go`.
