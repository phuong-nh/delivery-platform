#!/usr/bin/env bash
# Runs loadtest/run.py on the VM and brings back results/. Run it again after a
# dropped connection to pick up the same test.
set -euo pipefail
cd "$(dirname "$0")/../.."

usage="Usage: SSH_KEY_FILE=<private key> TRIPS_MONTH=<YYYY-MM> $0 [run.py options]"
: "${SSH_KEY_FILE:?$usage}" "${TRIPS_MONTH:?$usage}"

tf_output() { terraform -chdir=deploy/azure output -raw "$1"; }
host="$(tf_output admin_username)@$(tf_output public_ip)"
vm_id=$(tf_output vm_id)

# A new VM can keep the same IP, so host keys are stored by VM ID
vm() {
    ssh -i "$SSH_KEY_FILE" -o StrictHostKeyChecking=accept-new \
        -o HostKeyAlias="$vm_id" -o ServerAliveInterval=30 -o ConnectionAttempts=10 \
        "$@"
}

start_test() {
    echo "Waiting for the VM"
    vm "$host" cloud-init status --wait || [ $? -eq 2 ] # 2: only warnings

    echo "Copying the code"
    # .git/config can hold credentials. results/ is not copied, so git skips it
    {
        git ls-files -z --cached --others --exclude-standard -- ':!results'
        printf '.git\0'
    } | tar -cz --null --exclude=.git/config --exclude=.git/hooks \
        --ignore-failed-read -T - |
        vm "$host" 'mkdir -p app && tar -xz -C app && cd app &&
            git ls-files -z results | git update-index -z --skip-worktree --stdin'

    echo "Installing packages and downloading trips"
    vm "$host" bash -s "$TRIPS_MONTH" <<'REMOTE'
set -euo pipefail
cd app
for service in orders payments dispatch replayer; do
    python3 -m venv "services/$service/.venv"
    "services/$service/.venv/bin/pip" install -q -r "services/$service/requirements.txt"
done

trips="raw_data/${1%-*}/fhvhv_tripdata_$1.parquet"
if [ ! -f "$trips" ]; then
    mkdir -p "$(dirname "$trips")"
    curl -fsS --retry 3 -o "$trips.part" \
        "https://d37ci6vzurychx.cloudfront.net/trip-data/$(basename "$trips")"
    mv "$trips.part" "$trips"
fi
REMOTE

    local command="${PAYMENT_WORKERS:+PAYMENT_WORKERS=$PAYMENT_WORKERS }PYTHONUNBUFFERED=1"
    command+=" services/orders/.venv/bin/python loadtest/run.py $*"
    vm "$host" "cd app && touch loadtest.log &&
        tmux new-session -d -s loadtest '$command 2>&1 | tee loadtest.log'"
}

# loadtest.log exists until the results are fetched
if vm "$host" test -e app/loadtest.log; then
    echo "Picking up the earlier test"
else
    start_test "$@"
fi

vm -t "$host" tmux attach -t loadtest || true
if vm "$host" tmux has-session -t loadtest 2>/dev/null; then
    echo "Still running. Run this again to get back to it" >&2
    exit 1
fi

vm "$host" 'cd app && mkdir -p results && tail -n 20 loadtest.log >&2
    for run in results/*/; do [ ! -d "$run" ] || lscpu > "$run/cpu.txt"; done
    tar -cz results' | tar -xz
status=0
vm "$host" grep -q "'^Saved in'" app/loadtest.log || status=1
vm "$host" rm app/loadtest.log

[ $status -eq 0 ] || echo "The test failed, see the log above" >&2
echo "The VM still costs money until you run: terraform -chdir=deploy/azure destroy"
exit $status
