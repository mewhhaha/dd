#!/usr/bin/env bash
# Copy only the two public inputs the server needs. Run as the service user.
set -euo pipefail
umask 077

if [[ $# != 1 || ! -d "$1" ]]; then
  echo "Usage: $0 EXISTING_CONFIG_DIRECTORY" >&2
  exit 1
fi

ca="${DD_HTTPS_CA_FILE:-}"
if [[ -z "$ca" ]]; then
  for candidate in /etc/ssl/certs/ca-certificates.crt /etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem /etc/ssl/cert.pem; do
    if [[ -s "$candidate" ]]; then
      ca="$candidate"
      break
    fi
  done
fi
resolver="${DD_HTTPS_RESOLV_CONF:-/etc/resolv.conf}"
if [[ ! -s "$ca" || ! -s "$resolver" ]]; then
  echo "Set DD_HTTPS_CA_FILE and DD_HTTPS_RESOLV_CONF to readable, nonempty files" >&2
  exit 1
fi

stage="$(mktemp -d -- "$1/.dd-https.XXXXXXXX")"
trap 'rm -f -- "$stage/roots.pem" "$stage/resolv.conf"; rmdir -- "$stage"' EXIT
cat -- "$ca" >"$stage/roots.pem"
cat -- "$resolver" >"$stage/resolv.conf"
grep -q '^-----BEGIN CERTIFICATE-----' "$stage/roots.pem"
grep -Eq '^[[:space:]]*nameserver[[:space:]]+(\[?[0-9A-Fa-f]*:|[0-9]+\.)' "$stage/resolv.conf"
mv -fT -- "$stage/resolv.conf" "$1/https-resolv.conf"
mv -fT -- "$stage/roots.pem" "$1/https-ca.pem"
