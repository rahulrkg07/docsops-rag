# On-call Guide for New Engineers

## Before your first shift

- Get access to PagerDuty, the Grafana dashboards, and production `kubectl` through the access portal. Production access requires completing the "Safe Operations" training.
- Shadow one full week of on-call before taking the primary rotation.

## During an incident

1. Acknowledge the page within 5 minutes.
2. Open an incident channel named `#inc-<service>` with the `/incident open` Slack command.
3. Assign an incident commander. For SEV-1 the incident commander must be a senior engineer or engineering manager.
4. Prefer mitigation over root cause during the incident. Roll back first and investigate later.
5. Post status updates every 30 minutes for SEV-1 and SEV-2 incidents.

## Severity levels

- SEV-1: customer-facing outage or data loss affecting many customers. Wake people up.
- SEV-2: significant degradation, or an outage of a non-critical feature.
- SEV-3: minor issue with a workaround. Handle during business hours.

## After the incident

A postmortem is required for every SEV-1 and SEV-2 within 5 business days. Postmortems are blameless: they focus on systems and processes, not on individuals.

## Handover

At the end of your shift, write a handover note in `#oncall-handover` listing open incidents, ongoing mitigations and anything flaky you noticed.
