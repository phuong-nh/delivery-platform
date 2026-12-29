#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

usage="Usage: SSH_KEY_FILE=<private key> TRIPS_MONTH=<YYYY-MM> $0 [run.py options]"
: "${SSH_KEY_FILE:?$usage}" "${TRIPS_MONTH:?$usage}"

tf_output() { terraform -chdir=deploy/azure output -raw "$1"; }
host="$(tf_output admin_username)@$(tf_output public_ip)"
vm_id=$(tf_output vm_id)

vm() {
    ssh -i "$SSH_KEY_FILE" -o StrictHostKeyChecking=accept-new \
        -o HostKeyAlias="$vm_id" -o ServerAliveInterval=30 -o ConnectionAttempts=10 \
        "$@"
}

start_test() {
    echo "Waiting for the VM"
    vm "$host" cloud-init status --wait || [ $? -eq 2 ]

    echo "Copying the code"
    # .git/config can hold credentials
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
    vm "$host" "cd app && touch loadtest.log && tmux new-session -d -s loadtest '
        top -b -c -i -w 200 -d 15 > top.log & vmstat -t 15 > vmstat.log &
        $command 2>&1 | tee loadtest.log; kill 0'"
}

if vm "$host" test -e app/loadtest.log; then
    echo "Picking up the earlier test"
else
    start_test "$@"
fi

for _ in {1..10}; do
    vm "$host" 'while tmux has-session -t loadtest 2>/dev/null; do
        tail -n 5 -F --pid="$(tmux display -p -t loadtest "#{pane_pid}")" app/loadtest.log
    done; true' && break
    sleep 5
done

vm "$host" 'cd app && mkdir -p results && tail -n 20 loadtest.log >&2
    run=$(ls -d results/*/ | tail -n 1)
    [ -z "$run" ] || { lscpu > "$run/cpu.txt" && mv top.log vmstat.log "$run"; }
    tar -cz results' | tar -xz
status=0
vm "$host" grep -q "'^Saved in'" app/loadtest.log || status=1
vm "$host" rm app/loadtest.log

[ $status -eq 0 ] || echo "The test failed, see the log above" >&2
echo "The VM still costs money until you run: terraform -chdir=deploy/azure destroy"
exit $status
