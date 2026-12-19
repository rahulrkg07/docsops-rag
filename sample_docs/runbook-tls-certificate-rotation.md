# Runbook: TLS Certificate Rotation for Edge Gateway

Owner: Traffic Engineering. Pager: `traffic-oncall`.

## Background

Public certificates for `*.shop.example.com` are issued by our internal ACME client `certbot-operator` and stored in the Kubernetes secret `edge-tls` in namespace `edge`. Certificates are valid for 90 days and should renew automatically 30 days before expiry.

## When to use this runbook

Use it when the alert `EdgeCertExpiringSoon` fires (fewer than 14 days to expiry), which means automatic renewal has failed.

## Steps

1. Check the operator logs: `kubectl -n edge logs deploy/certbot-operator --since=24h | grep -i error`.
2. The most common failure is a DNS-01 challenge error with message `NXDOMAIN for _acme-challenge`. That means the DNS API token has expired. Rotate it in the vault path `secret/traffic/dns-api-token`.
3. Force a renewal: `kubectl -n edge annotate certificate edge-wildcard renew.now=true --overwrite`.
4. Verify the new expiry date: `echo | openssl s_client -connect shop.example.com:443 2>/dev/null | openssl x509 -noout -enddate`.
5. Edge gateway pods reload certificates from the secret every 5 minutes. A restart is not needed.

## Rollback

If the new certificate causes handshake failures, restore the previous secret version with `kubectl -n edge apply -f backup/edge-tls-previous.yaml`. Backups are taken automatically before each renewal.
