#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
repo=$PWD

if [[ $# -gt 1 || ( $# -eq 1 && $1 != --check ) ]]; then
    printf 'Usage: %s [--check]\n' "$0" >&2
    exit 2
fi

require_version() {
    local tool=$1 expected=$2 actual
    actual=$("$tool" --version) || return
    if [[ "$actual" != "$expected" && "$actual" != "$expected "* ]]; then
        printf 'Expected %s, found %s\n' "$expected" "$actual" >&2
        return 1
    fi
}

require_version goctl 'goctl version 1.11.0'
require_version protoc 'libprotoc 29.3'
require_version protoc-gen-go 'protoc-gen-go v1.36.12'
require_version protoc-gen-go-grpc 'protoc-gen-go-grpc 1.6.1'

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
mkdir -p app/gateway/api app/user/rpc app/shop/rpc app/trade/rpc app/social/rpc app/payment/rpc
cp "$repo/go.mod" .
cp "$repo/app/gateway/api/gateway.api" app/gateway/api/
cp "$repo/app/user/rpc/user.proto" app/user/rpc/
cp "$repo/app/shop/rpc/shop.proto" app/shop/rpc/
cp "$repo/app/trade/rpc/trade.proto" app/trade/rpc/
cp "$repo/app/social/rpc/social.proto" app/social/rpc/
cp "$repo/app/payment/rpc/payment.proto" app/payment/rpc/

goctl api go --home "$work/templates" --api app/gateway/api/gateway.api --dir app/gateway/api
goctl rpc protoc app/user/rpc/user.proto --home "$work/templates" \
    --go_out=app/user/rpc --go-grpc_out=app/user/rpc --zrpc_out=app/user/rpc --name-from-filename

goctl rpc protoc app/shop/rpc/shop.proto --home "$work/templates" \
    --go_out=app/shop/rpc --go-grpc_out=app/shop/rpc --zrpc_out=app/shop/rpc --name-from-filename

goctl rpc protoc app/trade/rpc/trade.proto --home "$work/templates" \
    --go_out=app/trade/rpc --go-grpc_out=app/trade/rpc --zrpc_out=app/trade/rpc --name-from-filename

goctl rpc protoc app/social/rpc/social.proto --home "$work/templates" \
    --go_out=app/social/rpc --go-grpc_out=app/social/rpc --zrpc_out=app/social/rpc --name-from-filename

goctl rpc protoc app/payment/rpc/payment.proto --home "$work/templates" \
    --go_out=app/payment/rpc --go-grpc_out=app/payment/rpc --zrpc_out=app/payment/rpc --name-from-filename

files=(
    app/gateway/api/internal/handler/routes.go
    app/gateway/api/internal/types/types.go
    app/user/rpc/internal/server/userserver.go
    app/user/rpc/user/user.go
    app/user/rpc/userpb/user.pb.go
    app/user/rpc/userpb/user_grpc.pb.go
    app/shop/rpc/internal/server/shopserver.go
    app/shop/rpc/shop/shop.go
    app/shop/rpc/shoppb/shop.pb.go
    app/shop/rpc/shoppb/shop_grpc.pb.go
    app/trade/rpc/internal/server/tradeserver.go
    app/trade/rpc/trade/trade.go
    app/trade/rpc/tradepb/trade.pb.go
    app/trade/rpc/tradepb/trade_grpc.pb.go
    app/social/rpc/internal/server/socialserver.go
    app/social/rpc/social/social.go
    app/social/rpc/socialpb/social.pb.go
    app/social/rpc/socialpb/social_grpc.pb.go
    app/payment/rpc/internal/server/paymentserver.go
    app/payment/rpc/payment/payment.go
    app/payment/rpc/paymentpb/payment.pb.go
    app/payment/rpc/paymentpb/payment_grpc.pb.go
)
result=0
for file in "${files[@]}"; do
    if [[ ${1:-} == --check ]]; then
        if ! diff -u -- "$repo/$file" "$file"; then result=1; fi
    else
        mkdir -p "$repo/$(dirname -- "$file")"
        cp -- "$file" "$repo/$file"
    fi
done
exit "$result"
