set -eu
# The job container's host name is its container id.
docker inspect --format 'Job container {{.Id}} {{.Name}}' "$(hostname)"
networks="$(docker inspect --format '{{range $name, $_ := .NetworkSettings.Networks}}{{println $name}}{{end}}' "$(hostname)")"
test "$(printf '%s' "$networks" | grep -c .)" = 1
echo "Job network: $networks"
cd .simulator
# INPUT_ARGS is split into separate arguments on purpose.
./simctl up $INPUT_ARGS --network "$networks" --qslib-server-port "$QSLIB_TEST_SERVER_PORT"
