# Security policy

## Supported versions

Only the latest release of `sukramj.dev/go-mqtt` receives fixes.

## Reporting a vulnerability

Report it privately through GitHub's private vulnerability reporting:
<https://github.com/SukramJ/go-mqtt/security/advisories/new>. Do not open a
public issue. Include the version, the protocol version (3.1.1 or 5.0), and
the bytes or steps that reproduce it.

## Scope

In scope: anything a broker, the network on a `tcp://` link, or a publisher
on a subscribed topic can do to a client — a crash, a hang, unbounded
memory or CPU, a wrong delivery, a leaked credential. Out of scope: the
consequences of a caller's own configuration (`tcp://` with a password,
`InsecureSkipVerify`), which the client logs but allows. The trust model is
in the README's "Security" section.
