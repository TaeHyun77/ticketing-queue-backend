#!/bin/sh
# 사용법: loadtest/run.sh <queue|gate|direct> [사람 수=10000] [초=180]
#
#   queue  : 대기열을 거쳐 예매한다
#   gate   : 대기열 서버 없이 같은 입장 규칙만 적용한다. 대기열 서버와 CPU를 나눠 쓰는 영향을 빼고 예약 서버만 잴 때 쓴다
#   direct : 같은 사람들이 아무 제한 없이 예약 서버로 바로 간다
#
# 환경변수
#   CAPACITY, PER_INTERVAL : 입장 정원과 주기마다 입장시키는 인원 (기본 2000, 450)
#   INTERVAL_MS            : 입장 주기 (기본 3000)
#   ZONES                  : 판매하는 구역 수, 구역마다 200석 (기본 150). 줄이면 측정 중에 매진된다
#   WHOLE=1                : 지금 화면처럼 구역이 아니라 회차의 모든 좌석(30,000석)을 조회한다
#   REFRESH=1              : 오픈 순간에 화면을 새로고침하고 등록한다
#   COLD=1                 : 배포 직후에 예매가 열리는 상황. 예약 서버를 다시 켜고 예열하지 않은 채 잰다
set -eu

MODE=${1:?"queue, gate, direct 가운데 하나를 넣어야 합니다"}
PEOPLE=${2:-10000}
DURATION=${3:-180}
export CAPACITY="${CAPACITY:-2000}" PER_INTERVAL="${PER_INTERVAL:-450}" INTERVAL_MS="${INTERVAL_MS:-3000}"
export LEASE_MS=$((INTERVAL_MS - 200)) # 서버 설정과 같이 주기보다 약간 짧게 둔다

cd "$(dirname "$0")/.."

# 예시 데이터를 지우지 않도록 볼륨이 따로인 loadtest 프로젝트로 실행한다
compose() { docker compose --progress quiet -p loadtest -f docker-compose.yml -f loadtest/docker-compose.loadtest.yml "$@"; }
sql() { compose exec -T mysql sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -N --default-character-set=utf8mb4 -uroot reserve_project' < "loadtest/$1"; }
reset() { sql reset.sql; compose exec -T redis-master redis-cli FLUSHALL > /dev/null; }
people() { compose run --rm --name loadtest-people "$@" loadtest node /loadtest/people.mjs; }

# 고친 코드 대신 예전 이미지를 재지 않도록 매번 빌드한다.
# 빌드 기록이 이미지에 붙으면 고친 것이 없어도 서버가 새로 만들어져 예열을 다시 해야 하므로 뺀다
export BUILDX_NO_DEFAULT_ATTESTATIONS=1
compose up -d --build --wait nginx reserve
sql seed.sql

if [ "${COLD:-0}" = 1 ]; then
    compose restart reserve
    compose up -d --wait reserve
else
    # 막 켠 서버는 JIT 컴파일이 요청 처리와 코어를 다퉈, 같은 일에 CPU를 세 배 넘게 쓴다.
    # 컴파일이 잦아들 때까지 예열하고, 예약 서버는 그동안만 코어를 더 받아 빨리 끝낸다 ( 코어 하나로는 8분 넘게 걸린다 )
    docker update --cpus 5 --cpuset-cpus 0-4 reserve > /dev/null
    for round in 1 2 3 4 5 6 7 8; do
        reset
        if people -e WARMUP=1 -e MODE=queue -e PEOPLE=7000 -e DURATION=50; then break; fi
    done
fi
docker update --cpus 1 --cpuset-cpus 0 reserve > /dev/null
reset

name="$(date +%m%d-%H%M%S)-$MODE-$PEOPLE"
mkdir -p loadtest/results
docker stats --format '{{.Name}} {{.CPUPerc}}' \
    | perl -ne 'BEGIN { $| = 1 } s/\e\[[0-9;]*[A-Za-z]//g; print time, " $_" if /%/' > "loadtest/results/$name.cpu" &
stats=$!
trap 'kill $stats 2>/dev/null || true' EXIT

people -e MODE="$MODE" -e PEOPLE="$PEOPLE" -e DURATION="$DURATION" -e ZONES="${ZONES:-150}" -e WHOLE="${WHOLE:-0}" -e REFRESH="${REFRESH:-0}" -e COLD="${COLD:-0}" \
    -e STATS_FILE="/loadtest/results/$name.cpu" -e RESULT_FILE="/loadtest/results/$name.json"
sql check.sql
echo "결과 파일: loadtest/results/$name.json"
