#!/bin/sh
# Create a throwaway cluster CA and one certificate per node, for a test cluster.
#
#   scripts/gen_test_certs.sh OUT_DIR NODE=SAN[,SAN...] [NODE=SAN[,SAN...] ...]
#
# Each SAN is `IP:<address>` or `DNS:<name>`. A node's certificate must name every address
# peers dial it at (or the shared name set with ATOMIC_TLS_SERVER_NAME), because clients
# verify it. Every node, driver included, both listens and dials, so each certificate is
# valid for server and client use.
#
# Output, laid out like the Kubernetes Secret the Helm chart mounts:
#
#   OUT_DIR/ca.crt, OUT_DIR/ca.key       the cluster CA (keep ca.key off the nodes)
#   OUT_DIR/<node>/ca.crt                the CA certificate
#   OUT_DIR/<node>/tls.crt, tls.key      the node certificate and its PKCS#8 key
#
# Example, a driver and two workers on one network:
#
#   scripts/gen_test_certs.sh certs \
#     driver=IP:10.0.0.1 worker1=IP:10.0.0.2 worker2=IP:10.0.0.3
#
# Certificates last 30 days. This is for tests and evaluation; use your own PKI (or
# cert-manager) for a real cluster.
set -eu

DAYS=30

if [ "$#" -lt 2 ]; then
    sed -n '2,/^set -eu/p' "$0" | sed '$d; s/^# \{0,1\}//' >&2
    exit 2
fi

out=$1
shift
mkdir -p "$out"

if [ ! -f "$out/ca.key" ]; then
    openssl ecparam -genkey -name prime256v1 | openssl pkcs8 -topk8 -nocrypt -out "$out/ca.key"
    openssl req -x509 -new -key "$out/ca.key" -sha256 -days "$DAYS" \
        -subj "/CN=atomic-test-ca" -out "$out/ca.crt" \
        -addext "basicConstraints=critical,CA:TRUE" \
        -addext "keyUsage=critical,keyCertSign,cRLSign"
fi

for spec in "$@"; do
    node=${spec%%=*}
    sans=${spec#*=}
    if [ "$node" = "$spec" ] || [ -z "$sans" ]; then
        echo "gen_test_certs.sh: '$spec' is not NODE=SAN[,SAN...]" >&2
        exit 2
    fi
    dir="$out/$node"
    mkdir -p "$dir"
    openssl ecparam -genkey -name prime256v1 | openssl pkcs8 -topk8 -nocrypt -out "$dir/tls.key"
    openssl req -new -key "$dir/tls.key" -subj "/CN=$node" -out "$dir/tls.csr"
    printf 'basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=%s\n' \
        "$sans" >"$dir/tls.ext"
    openssl x509 -req -in "$dir/tls.csr" -CA "$out/ca.crt" -CAkey "$out/ca.key" \
        -CAcreateserial -days "$DAYS" -sha256 -extfile "$dir/tls.ext" -out "$dir/tls.crt"
    cp "$out/ca.crt" "$dir/ca.crt"
    rm -f "$dir/tls.csr" "$dir/tls.ext"
    chmod 600 "$dir/tls.key"
    echo "wrote $dir/{ca.crt,tls.crt,tls.key} for $sans"
done
