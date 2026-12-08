#!/usr/bin/env bash
# Regenerates the TEST-ONLY cluster TLS fixtures (issue #2302), ECDSA P-384
# (issue #2575: no P-256 on the cluster channel). Never use these
# keys outside tests: the private keys are committed.
#   ca.pem             — the cluster CA (its key is discarded)
#   node.pem/.key      — a node cert signed by the CA (localhost, 127.0.0.1)
#   client.pem/.key    — a second peer cert signed by the CA
#   rogue.pem/.key     — a cert signed by an unrelated CA (must be refused)
set -euo pipefail
# Needs OpenSSL 3 (LibreSSL emits EC keys rustls cannot parse).
openssl version | grep -q "^OpenSSL [3-9]" || { echo "gen.sh needs OpenSSL 3+" >&2; exit 1; }
cd "$(dirname "$0")"
k() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -pkeyopt ec_param_enc:named_curve -out "$1"; }
k ca.key
openssl req -x509 -new -key ca.key -sha384 -days 36500 -subj "/CN=nanobpm test cluster CA" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" -out ca.pem
printf "subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth,clientAuth\n" > ext.cnf
for n in node client; do
  k "$n.key"
  openssl req -new -key "$n.key" -subj "/CN=$n" -out "$n.csr"
  openssl x509 -req -in "$n.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 36500 -sha384 -extfile ext.cnf -out "$n.pem"
done
k rogue-ca.key
openssl req -x509 -new -key rogue-ca.key -sha384 -days 36500 -subj "/CN=rogue" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign" -out rogue-ca.pem
k rogue.key
openssl req -new -key rogue.key -subj "/CN=rogue" -out rogue.csr
openssl x509 -req -in rogue.csr -CA rogue-ca.pem -CAkey rogue-ca.key -CAcreateserial -days 36500 -sha384 -extfile ext.cnf -out rogue.pem
rm -f ./*.csr ./*.srl ext.cnf ca.key rogue-ca.key rogue-ca.pem
