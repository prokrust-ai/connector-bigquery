#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

# With no arguments, run the complete local suite.
if [ "$#" -eq 0 ]; then set -- rust crds chart reference admission; fi
rust=false crds=false chart=false reference=false admission=false
for check do
    case "$check" in
        syntax) sh -n scripts/check.sh ;;
        rust) rust=true ;;
        crds) crds=true ;;
        chart) chart=true ;;
        reference) reference=true ;;
        admission) admission=true ;;
        *) echo "Unknown check: $check" >&2; exit 2 ;;
    esac
done

if "$rust"; then
    cargo fmt -- --check
    cargo clippy --all-targets --all-features --locked -- -D warnings
    cargo test --all-targets --all-features --locked
fi
if "$crds"; then
    helm lint charts/prokrust-bigquery-crds --strict
    if ! "$reference"; then
        helm template connector-bigquery-crds charts/prokrust-bigquery-crds --namespace connector-check > /dev/null
    fi
fi
if ! "$chart" && ! "$reference" && ! "$admission"; then exit 0; fi

set --
if "$reference"; then set -- --check-reference; fi
if "$admission"; then set -- "$@" --check-admission; fi
output=$(mktemp -d)
trap 'rm -rf "$output"' 0
release=1.0.0-rc.1
image_digest=sha256:1111111111111111111111111111111111111111111111111111111111111111
image="ar.prokrust.io/prokrust/connector-bigquery@$image_digest"
descriptor_digest=$(python3 scripts/package-descriptor.py "$@" --release "$release" \
    --runtime-digest "$image_digest" --controller-digest "$image_digest" --output "$output")
if ! "$chart"; then exit 0; fi

set -- --set-string controllerImage="$image" --set-string runtimeImage="$image" \
    --set-string descriptorDigest="$descriptor_digest"
helm package charts/connector-bigquery --destination "$output" --version "$release" --app-version "$release"
helm lint "$output/connector-bigquery-$release.tgz" --strict "$@"
helm template connector-bigquery "$output/connector-bigquery-$release.tgz" \
    --namespace connector-check "$@" > "$output/controller.yaml"
# Exercise both the opted-in manager policy and its packaged values schema.
helm template connector-bigquery "$output/connector-bigquery-$release.tgz" \
    --namespace connector-check "$@" --set-json 'runtimeServiceAccountManagers={"workspace":["installer"]}' \
    --set-json 'workspaceRbacBindings=["workspace","another"]' > "$output/account-manager.yaml"
grep -Fq '\"workspaceRbacBindings\":[]' "$output/controller.yaml"
grep -Fq '\"workspaceRbacBindings\":[\"workspace\",\"another\"]' "$output/account-manager.yaml"
grep -Fq 'request.userInfo.username in variables.runtimeServiceAccountManagers[request.namespace]' "$output/account-manager.yaml"
if grep -Fq 'variables.runtimeServiceAccountManagers' "$output/controller.yaml"; then
    echo 'manager policy unexpectedly enabled by default' >&2
    exit 1
fi
if helm template connector-bigquery "$output/connector-bigquery-$release.tgz" \
    --namespace connector-check "$@" --set-string runtimeServiceAccountManagers.workspace=installer \
    > "$output/account-manager-invalid.yaml" 2> "$output/account-manager-invalid.log"; then
    echo 'expected a list of exact manager usernames per workspace' >&2
    exit 1
fi
grep -Fq "at '/runtimeServiceAccountManagers/workspace': got string, want array" "$output/account-manager-invalid.log" || {
    cat "$output/account-manager-invalid.log" >&2
    exit 1
}
cmp descriptor/connection-v1.json charts/connector-bigquery/files/registry/connection-v1.json
cmp descriptor/selector-v1.json charts/connector-bigquery/files/registry/selector-v1.json

# A projected source identity is installer-owned and must have the matching admission permission.
expected='runtimeSourceTokenAudience requires protected runtime roots and an exact runtimeTokenAudiences entry'
audience=https://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider
if helm template connector-bigquery "$output/connector-bigquery-$release.tgz" \
    --namespace connector-check "$@" --set-string runtimeSourceTokenAudience="$audience" \
    > "$output/rejected.yaml" 2> "$output/rejected.log"; then
    echo 'source token audience unexpectedly accepted without admission allowlist' >&2
    exit 1
fi
grep -Fq "$expected" "$output/rejected.log" || { cat "$output/rejected.log" >&2; exit 1; }
helm template connector-bigquery "$output/connector-bigquery-$release.tgz" \
    --namespace connector-check "$@" --set-string runtimeSourceTokenAudience="$audience" \
    --set-string "runtimeTokenAudiences[0]=$audience" > "$output/federation.yaml"
if helm template connector-bigquery "$output/connector-bigquery-$release.tgz" \
    --namespace connector-check "$@" --set-string runtimeSourceTokenAudience="$audience" \
    --set-string "runtimeTokenAudiences[0]=$audience" --set protectRuntimeRoots=false \
    > "$output/unprotected.yaml" 2> "$output/unprotected.log"; then
    echo 'source token audience unexpectedly accepted without runtime protection' >&2
    exit 1
fi
grep -Fq "$expected" "$output/unprotected.log" || { cat "$output/unprotected.log" >&2; exit 1; }
