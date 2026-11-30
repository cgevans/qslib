set -u
# After a cancel, the main step's commands may still be running.
pkill -f 'simctl up'
for _ in $(seq 60); do
    pgrep -f 'docker[- ]compose' >/dev/null || break
    sleep 1
done
(cd "$GITHUB_WORKSPACE/.simulator" && ./simctl down)
cd "${RUNNER_TEMP:-/tmp}"
docker compose --project-name "$SIMCTL_PROJECT" down --volumes --remove-orphans
