#!/bin/sh
set -eu
umask 077

if [ "$#" -ne 1 ] || [ -z "$1" ]; then
    printf 'Usage: %s TLS_DIRECTORY\n' "$0" >&2
    exit 2
fi

case $1 in
    /*) directory=$1 ;;
    *) directory=./$1 ;;
esac

if [ -e "$directory" ] || [ -L "$directory" ]; then
    printf 'TLS directory already exists: %s\n' "$directory" >&2
    exit 1
fi

parent=$(dirname "$directory")
mkdir -p "$parent"
stage=$(mktemp -d "$parent/.starter-tls.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
trap 'exit 1' HUP INT TERM

cat >"$stage/extensions" <<'EOF'
[req]
distinguished_name = distinguished_name

[distinguished_name]

[ca]
basicConstraints = critical, CA:TRUE, pathlen:0
keyUsage = critical, keyCertSign
subjectKeyIdentifier = hash

[peer]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = DNS:localhost
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid,issuer
EOF

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 \
    -out "$stage/ca-key.pem"
openssl req -new -x509 -sha256 -days 365 -subj '/CN=Rafter Starter CA' \
    -key "$stage/ca-key.pem" -out "$stage/ca.pem" \
    -config "$stage/extensions" -extensions ca

for node in 1 2 3; do
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 \
        -out "$stage/node-$node-key.pem"
    openssl req -new -sha256 -subj "/CN=rafter-starter-node-$node" \
        -key "$stage/node-$node-key.pem" -out "$stage/node.csr" \
        -config "$stage/extensions"
    openssl x509 -req -sha256 -days 365 -in "$stage/node.csr" \
        -CA "$stage/ca.pem" -CAkey "$stage/ca-key.pem" \
        -set_serial "$node" -out "$stage/node-$node.pem" \
        -extfile "$stage/extensions" -extensions peer
done

# Use a fresh transport cluster ID for each independently provisioned demo.
openssl rand -hex 16 >"$stage/cluster-id"

mkdir "$directory"
mv "$stage/ca.pem" "$stage"/node-*.pem "$directory/"
mv "$stage/cluster-id" "$directory/"
