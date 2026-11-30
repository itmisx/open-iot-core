# Connection troubleshooting

The two failures that show up most often when connecting a first device or AWS SDK, and
where to find the real cause.

## A device gets `NotAuthorized`

The `device-scoped` policy written by `init` allows exactly one prefix, scoped to the device
name:

```
Connect     clientId must equal the device name
Publish     $aws/things/<device-name>/*
Subscribe   $aws/things/<device-name>/*
```

Two usages are therefore rejected — **this matches AWS behaviour and is not a fault**:

- a random `clientId` (the default in most GUI clients);
- subscribing to a flat topic such as `sensors/temp` — a flat topic cannot be scoped per
  device, any device could read and write the same topic, and policy variables would lose
  their meaning.

The real cause is recorded in the server log's "connection denied" / "authorization denied"
lines, with action, resource, decision, the matching statement index and the resolved value
of every policy variable. It can also be verified through the console's **policy debugger**,
without connecting a real device.

When you need a different topic layout, spell that prefix out in the policy and keep policy
variables such as `${iot:ClientId}` where you can, so one policy still scopes per device.
Every policy variable is listed in
[capabilities and compatibility](capabilities.en.md#capability-matrix).

## `boto3` / the `aws` CLI reports `invalid character '<'`

`endpoint_url` **must include the `/api/aws` prefix**. Without it the request lands on the
console index page and returns HTML, so the SDK fails to parse JSON and reports
`invalid character '<'` — which does not indicate the real cause.

Two more things:

- the region must be in the node's allow-list (`aws_api.region`);
- credentials are access keys, issued with `openiotd awskey create --role operator` or from
  the console's "Access control" page. They are separate from the admin token used to sign
  in to the console.

The full procedure is in the **tutorial** inside the console (global actions, right of the
title bar); its source is under [`docs/tutorial/`](tutorial/).

## Certificates, TLS and endpoints

- Handshake metrics: `openiot_tls_handshakes_total{result=...}`, `tls_handshake_in_flight`,
  `tls_handshake_peak`, `tls_handshake_capacity`. The specific reason a handshake failed is
  not written to the log yet.
- Changing a hostname requires an updated server certificate, not a new device CA; every
  issuing node in a cluster must share the same device CA. See
  [certificate configuration](../deploy/README.md#证书配置).
- `serve` never initializes the data directory. With a mistyped `data_dir`, `serve` starts an
  empty cluster and presents as "every device fails authentication"; check the effective
  `data_dir` with `openiotd config print` first.

## Still failing

Read [deployment limitations and validation coverage](limitations.en.md) before deploying to
production: delivery boundaries during cluster failures, the eventual-consistency window for
retained messages and the bound on revocation propagation are recorded there. Several of them
look like defects but are known boundaries.
