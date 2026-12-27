// 예매가 열리는 순간 몰려온 사람들을 흉내 내는 부하 생성기
//
// - 대기열 앞은 open: 사람이 오는 시각을 미리 정해 두고, 서버가 느려져도 그대로 보낸다
// - 예약 서버는 closed: 대기열이 정한 인원만 들어가고, 한 명이 나가야 다음 사람이 들어간다
// - 입장한 뒤에는 화면과 같은 순서로 요청하며, 사람이 고민하는 시간을 줄이지 않는다
// - 오류를 만난 사람은 다시 시도하지 않고 포기한다. 제한 없이 들어오는 쪽에 유리한 가정이다
import http from 'node:http';
import net from 'node:net';
import fs from 'node:fs';
import { createHmac, randomUUID } from 'node:crypto';
import { fork } from 'node:child_process';
import { monitorEventLoopDelay, performance } from 'node:perf_hooks';

const env = process.env;
const MODE = env.MODE ?? 'queue';                     // queue: 대기열을 거침, gate: 입장 규칙만 흉내 냄, direct: 제한 없이 바로 감
const PEOPLE = Number(env.PEOPLE ?? 10000);
const DURATION_MS = Number(env.DURATION ?? 180) * 1000;
const ZONES = Number(env.ZONES ?? 150);               // 판매하는 구역 수 (구역마다 200석)
const WHOLE = env.WHOLE === '1';                      // 구역이 아니라 회차의 모든 좌석을 조회하는지
const REFRESH = env.REFRESH === '1';                  // 오픈 순간 화면을 새로고침하고 등록하는지
const WARMUP = env.WARMUP === '1';                    // 예열: 다른 사람들이 고르게 와서 고민 없이 예매한다. 더 필요하면 종료 코드 1
const WORKERS = MODE === 'gate' ? 1 : 3;              // 입장 규칙은 모두를 함께 세어야 하므로 한 프로세스가 맡는다
const TIMEOUT_MS = 10000;                             // 10초 동안 응답이 없으면 오류로 보고 포기한다
const OPENING_MS = 30000;                             // 몰림이 이어지는 구간. 이 뒤와 나눠서 판정한다

const VENUE = 1, PERFORMANCE = 1, SCHEDULE = 1;
const QUEUE_TYPE = `performance_${PERFORMANCE}`;
const CAPACITY = Number(env.CAPACITY ?? 2000), PER_INTERVAL = Number(env.PER_INTERVAL ?? 450), INTERVAL_MS = Number(env.INTERVAL_MS ?? 3000);
const SLO_MS = { '좌석 조회': 500, '좌석 선점': 300, '결제 확정': 500 };

const SERVER = { host: 'nginx', port: 90 };
const agent = new http.Agent({ keepAlive: true, maxSockets: Infinity });

let T0 = Number(env.T0);
let inFlight = 0;
const records = [];                                   // [이름, 시작 시각, 걸린 시간, 상태]
const people = [];                                    // 사람마다 도착, 입장, 퇴장 시각과 결과

// --- 요청 ---

// 연결 실패와 시간 초과는 상태 0으로 남긴다
function call(name, method, path, { headers = {}, body } = {}) {
    const at = Date.now() - T0, started = performance.now();
    const payload = body && JSON.stringify(body);
    inFlight++;

    return new Promise((resolve) => {
        let finished = false;
        const finish = (status, res, text = '') => {
            // 응답을 받던 중에 시간이 초과되면 요청과 응답 양쪽에서 오류가 온다
            if (finished) return;
            finished = true;
            inFlight--;
            records.push([name, at, performance.now() - started, status]);
            resolve({ status, headers: res?.headers ?? {}, text });
        };
        const send = () => {
            const req = http.request({
                ...SERVER, method, path, agent,
                signal: AbortSignal.timeout(TIMEOUT_MS),
                headers: { ...headers, ...(payload && { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) }) },
            }, (res) => {
                let text = '';
                res.setEncoding('utf8');
                res.on('data', (chunk) => { text += chunk; });
                res.on('end', () => finish(res.statusCode, res, text));
                res.on('error', () => finish(0));
            });
            req.on('error', (e) => {
                // nginx가 막 닫은 연결을 다시 쓴 경우는 서버 오류가 아니므로 새 연결로 보낸다
                if (req.reusedSocket && e.code === 'ECONNRESET') send(); else finish(0);
            });
            req.end(payload);
        };
        send();
    });
}

// 순번을 기다리다가 입장 알림을 받으면 끝난다. 연결이 끊기면 브라우저처럼 3초 뒤 다시 연결한다
function waitForTurn(headers) {
    return new Promise((resolve) => {
        const connect = () => {
            let closed = false;
            const reconnect = () => {
                if (closed) return;
                closed = true;
                records.push(['대기 연결 끊김', Date.now() - T0, 0, 0]);
                setTimeout(connect, 3000);
            };
            const req = http.get({
                ...SERVER, agent: false,
                path: `/queue/stream?${new URLSearchParams({ queueType: QUEUE_TYPE })}`, headers,
            }, (res) => {
                let buffer = '';
                res.setEncoding('utf8');
                res.on('data', (chunk) => {
                    buffer += chunk;
                    for (let end; (end = buffer.indexOf('\n\n')) >= 0; buffer = buffer.slice(end + 2)) {
                        const event = /^event:\s*(\w+)/m.exec(buffer.slice(0, end))?.[1];
                        if (event !== 'confirmed' && event !== 'cancelled') continue;
                        closed = true;
                        req.destroy();
                        resolve(event === 'confirmed');
                        return;
                    }
                });
                res.on('close', reconnect);
            });
            req.on('error', reconnect);
        };
        connect();
    });
}

// gate: 대기열 서버가 쓰는 CPU를 빼고 예약 서버만 재기 위해, 같은 규칙으로 온 순서대로 들여보낸다
const gate = { quota: 0, inside: 0, waiting: [], entered: [] };

function openGate() {
    // 대기열 서버와 같이, 최근 한 주기 안에 들어온 사람은 이번 주기의 몫에서 뺀다
    const recent = gate.entered.filter((at) => at > Date.now() - (INTERVAL_MS - 200)).length;
    gate.quota = Math.min(PER_INTERVAL - recent, CAPACITY - gate.inside);
    while (gate.quota > 0 && gate.waiting.length > 0) enterGate(gate.waiting.shift());
}

function enterGate(resolve) {
    gate.quota--;
    gate.inside++;
    gate.entered.push(Date.now());
    resolve();
}

const passGate = () => new Promise((resolve) => {
    if (gate.quota > 0 && gate.waiting.length === 0) enterGate(resolve); else gate.waiting.push(resolve);
});

const jwt = (claims, secret) => {
    const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
    const content = `${encode({ alg: 'HS256' })}.${encode({ ...claims, exp: Math.floor(Date.now() / 1000) + 7200 })}`;
    return `${content}.${createHmac('sha256', secret).update(content).digest('base64url')}`;
};

// --- 사람 ---

// 사람마다 같은 난수를 쓰면 대기열이 있을 때와 없을 때 도착 시각과 취향이 똑같아진다
function randomFor(seed) {
    let state = (seed + 1) * 0x9e3779b9;
    return () => {
        state = (state + 0x6d2b79f5) | 0;
        let t = Math.imul(state ^ (state >>> 15), 1 | state);
        t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}

class Leave extends Error {}

// 70%는 오픈 뒤 5초 안에, 나머지는 이어지는 55초 동안 온다
const arrivalOf = (random) => {
    if (WARMUP) return random() * DURATION_MS;
    return random() < 0.7 ? random() * 5000 : 5000 + random() * 55000;
};

async function live(index) {
    const random = randomFor(index);
    const userId = `load${index}`;
    const me = { arrivedAt: arrivalOf(random), result: '도착 전' };
    people.push(me);

    // 측정이 끝날 때까지 남은 행동은 하지 않고 멈춘다
    const sleep = async (ms) => {
        if (Date.now() + ms - T0 > DURATION_MS) await new Promise(() => {});
        await new Promise((resolve) => setTimeout(resolve, ms));
    };
    const think = (min, max) => sleep(WARMUP ? 0 : (min + random() * (max - min)) * 1000);
    const must = async (name, ...request) => {
        const response = await call(name, ...request);
        if (response.status !== 200) throw new Leave(`오류로 포기: ${name}`);
        return response;
    };

    await sleep(Math.max(0, T0 + me.arrivedAt - Date.now()));
    me.result = '대기 중';
    const auth = { Authorization: `Bearer ${jwt({ username: userId, name: userId, email: 'load@test.invalid', role: 'ROLE_MEMBER', category: 'access' }, env.JWT_SECRET)}` };

    try {
        if (REFRESH) {
            await Promise.all([
                must('내 정보', 'GET', '/reserve/member/info', { headers: auth }),
                must('공연 목록', 'GET', `/reserve/performanceSchedule/get/list/${VENUE}`),
            ]);
        }

        let queueToken;
        if (MODE === 'queue') {
            const body = { queueType: QUEUE_TYPE };
            await must('대기열 등록', 'POST', '/queue/register', { body, headers: auth });
            if (!await waitForTurn(auth)) throw new Leave('대기열에서 빠짐');
            me.enteredAt = Date.now() - T0;
            const { headers } = await must('입장 토큰', 'GET', `/queue/create/cookie?${new URLSearchParams(body)}`, { headers: auth });
            queueToken = headers['set-cookie'][0].split(';')[0].split('=').slice(1).join('=');
            await must('토큰 확인', 'POST', '/queue/isValidateToken', { body, headers: { ...auth, 'X-Queue-Token': queueToken } });
        } else {
            if (MODE === 'gate') await passGate();
            me.enteredAt = Date.now() - T0;
            // 입장 토큰을 받고 화면을 옮기는 동안 사람마다 다르게 걸리는 시간
            if (MODE === 'gate') await sleep(Math.random() * 300);
            queueToken = jwt({ sub: userId, queueType: QUEUE_TYPE }, env.QUEUE_TOKEN_SECRET);
        }

        me.result = '예매 중';
        await must('회차 조회', 'GET', `/reserve/performanceSchedule/get/list/${VENUE}/${PERFORMANCE}`);
        await think(2, 6);
        const seatNumbers = await holdSeats(random, think, must, { ...auth, 'X-Queue-Token': queueToken });

        await think(15, 45);
        await must('결제 확정', 'POST', '/reserve/confirm', {
            headers: { ...auth, 'idempotency-key': randomUUID() },
            body: { reservationNumber: randomUUID(), rewardDiscountAmount: 0, seatNumbers, performanceScheduleId: SCHEDULE },
        });
        me.result = '예매 성공';
    } catch (e) {
        if (!(e instanceof Leave)) throw e;
        me.result = e.message;
    }

    if (me.enteredAt === undefined) return;
    me.leftAt = Date.now() - T0;
    if (MODE === 'gate') gate.inside--;
    if (MODE === 'queue') await call('자리 반납', 'POST', '/queue/cancel', { body: { queueType: QUEUE_TYPE }, headers: auth });
}

// 구역을 골라 빈 좌석을 보고 고민한 뒤 선점한다. 그 사이 남이 가져갔으면(409) 다시 고른다
async function holdSeats(random, think, must, headers) {
    const count = [1, 1, 1, 2, 2, 2, 2, 2, 3, 4][Math.floor(random() * 10)];

    for (let fullZones = 0, conflicts = 0; fullZones < 5;) {
        // 앞 구역일수록 인기가 많다. 구역의 앞 25%에 사람의 절반이 몰린다
        const zoneIndex = Math.floor(ZONES * random() ** 2);
        const zone = 'ABCDEFGHIJ'[Math.floor(zoneIndex / 15)] + (zoneIndex % 15 + 1);
        const { text } = await must('좌석 조회', 'GET', `/reserve/seat/get/list/${SCHEDULE}${WHOLE ? '' : `/${zone}`}`, { headers });
        const free = JSON.parse(seatsOf(zone, text)).filter((seat) => !seat.isReserved).map((seat) => seat.seatNumber);

        if (free.length < count) {
            fullZones++;
            await think(2, 5);
            continue;
        }

        const start = Math.floor(random() * (free.length - count + 1));
        const seatNumbers = free.slice(start, start + count);
        await (conflicts === 0 ? think(8, 25) : think(3, 8));

        const { status } = await call('좌석 선점', 'POST', '/reserve/hold', { headers, body: { seatNumbers, performanceScheduleId: SCHEDULE } });
        if (status === 200) return seatNumbers;
        if (status !== 409) throw new Leave('오류로 포기: 좌석 선점');
        conflicts++;
    }
    throw new Leave('매진으로 나감');
}

// 모든 좌석을 조회하면 응답이 커서 생성기가 먼저 밀리므로, 고른 구역의 좌석만 잘라 해석한다
function seatsOf(zone, text) {
    const first = text.indexOf(`"${zone}-`), last = text.lastIndexOf(`"${zone}-`);
    return `[${text.slice(text.lastIndexOf('{', first), text.indexOf('}', last) + 1)}]`;
}

// --- 작업 프로세스: 사람을 나눠 맡는다 ---

async function runWorker(worker) {
    const delay = monitorEventLoopDelay({ resolution: 10 });
    for (let index = worker; index < PEOPLE; index += WORKERS) live(WARMUP ? 30000 + index : index);

    setTimeout(() => {
        delay.enable();
        if (MODE === 'gate') { openGate(); setInterval(openGate, INTERVAL_MS); }
    }, Math.max(0, T0 - Date.now()));
    await new Promise((resolve) => setTimeout(resolve, T0 + DURATION_MS - Date.now()));
    delay.disable();
    // 보낸 요청의 결과는 모두 받고 끝내야 DB와 숫자가 맞는다
    while (inFlight > 0) await new Promise((resolve) => setTimeout(resolve, 100));

    process.send({ records, people, delayMs: delay.percentile(99) / 1e6 - 10 }, () => process.exit(0));
}

// --- 부모 프로세스: 서버 상태를 1초마다 기록하고 결과를 모은다 ---

// 안에 있는 사람과 입장 시각은 Redis에서 읽는다. 알림은 늦게 도착할 수 있으므로 서버가 들여보낸 시각으로 판정한다
const enteredTimes = new Map();
const readInside = () => new Promise((resolve) => {
    const socket = net.connect(6379, 'redis-master', () => socket.write(`ZRANGE ${QUEUE_TYPE}:user-queue:allow 0 -1 WITHSCORES\r\n`));
    let reply = '';
    socket.setEncoding('utf8');
    socket.on('data', (chunk) => {
        reply += chunk;
        const values = reply.split('\r\n').filter((line) => line && !/^[*$]/.test(line));
        if (!reply.endsWith('\r\n') || values.length < Number(/^\*(\d+)/.exec(reply)[1])) return;
        // 점수는 입장권이 만료되는 시각이라, 모두 같은 시간만큼 뒤로 밀린 입장 시각과 같다
        for (let i = 0; i < values.length; i += 2) enteredTimes.set(values[i], Number(values[i + 1]));
        resolve(values.length / 2);
        socket.destroy();
    });
    socket.on('error', () => resolve(NaN));
});

async function metricsOf(server) {
    const metrics = await fetch(`http://${server}:9292/actuator/prometheus`, { signal: AbortSignal.timeout(900) })
        .then((response) => response.text()).catch(() => '');
    return (name, label = '') => Number(metrics.split('\n').find((line) => line.startsWith(`${name}{`) && line.includes(label))?.split(' ').at(-1));
}

async function sampleServer() {
    const read = await metricsOf('reserve');
    return {
        at: Date.now() - T0,
        connectionWaiting: read('hikaricp_connections_pending'),
        busyThreads: read('tomcat_threads_busy_threads', 'name="http-nio-8080"'),
        inside: MODE === 'queue' ? await readInside() : NaN,
    };
}

// 켠 뒤로 JIT 컴파일에 쓴 시간. 서버마다 따로 구한다
const compiledMs = () => Promise.all(['reserve', 'queueing-back-1', 'queueing-back-2', 'queueing-back-3']
    .map(async (server) => (await metricsOf(server))('jvm_compilation_time_ms_total')));

const percentile = (sorted, p) => sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * p) - 1)];
const largest = (values) => values.reduce((max, value) => (value > max ? value : max), 0);
const isError = ([name, , , status]) => status !== 200 && !(name === '좌석 선점' && status === 409);

// 한 주기에 정한 인원보다 많이 들어가지 않았는지 본다. 주기는 설정값보다 0.2초까지 짧아질 수 있어 0.3초를 뺀 창으로 센다
function largestEntrance(times) {
    times.sort((a, b) => a - b);
    let max = 0;
    for (let start = 0, end = 0; end < times.length; end++) {
        while (times[end] - times[start] > INTERVAL_MS - 300) start++;
        max = Math.max(max, end - start + 1);
    }
    return max;
}

// 사람들의 기록으로 동시에 안에 있던 인원을 센다
function mostInside(persons) {
    const changes = persons.filter((p) => p.enteredAt !== undefined)
        .flatMap((p) => [[p.enteredAt, 1], [p.leftAt ?? Infinity, -1]]).sort((a, b) => a[0] - b[0]);
    let inside = 0, max = 0;
    for (const [, change] of changes) max = Math.max(max, inside += change);
    return max;
}

function readCpu(path) {
    if (!path || !fs.existsSync(path)) return {};
    const usage = {};
    for (const line of fs.readFileSync(path, 'utf8').split('\n')) {
        const [time, name, percent] = line.split(' ');
        const at = Number(time) * 1000 - T0;
        if (percent && at >= 0 && at <= DURATION_MS) (usage[name] ??= []).push(parseFloat(percent));
    }
    return Object.fromEntries(Object.entries(usage).map(([name, values]) => [name, {
        average: Math.round(values.reduce((a, b) => a + b, 0) / values.length), max: Math.round(largest(values)),
    }]));
}

function summarize(results, samples) {
    const all = results.flatMap((result) => result.records), persons = results.flatMap((result) => result.people);
    const requests = {};
    for (const name of new Set(all.map((record) => record[0]))) {
        const mine = all.filter((record) => record[0] === name);
        const durations = (from, to) => mine.filter(([, at]) => at >= from && at < to).map(([, , ms]) => ms).sort((a, b) => a - b);
        const opening = durations(0, OPENING_MS), later = durations(OPENING_MS, Infinity), whole = durations(0, Infinity);
        requests[name] = {
            count: mine.length, errors: mine.filter(isError).length, conflicts: mine.filter((record) => record[3] === 409).length,
            timeouts: mine.filter((record) => record[3] === 0).length,
            p50: percentile(whole, 0.5), p99Opening: percentile(opening, 0.99), p99Later: percentile(later, 0.99), max: whole.at(-1),
        };
    }

    const outcome = {};
    for (const { result } of persons) outcome[result] = (outcome[result] ?? 0) + 1;
    const entered = persons.filter((p) => p.enteredAt !== undefined);
    const waited = entered.map((p) => p.enteredAt - p.arrivedAt).sort((a, b) => a - b);
    const seconds = Array(Math.ceil(DURATION_MS / 1000)).fill(0);
    for (const [name, at] of all) if (/내 정보|공연 목록|회차 조회|좌석|결제/.test(name) && at < DURATION_MS) seconds[Math.floor(at / 1000)]++;

    return {
        mode: MODE, people: PEOPLE, durationSeconds: DURATION_MS / 1000, zones: ZONES, whole: WHOLE, refresh: REFRESH, cold: env.COLD === '1',
        capacity: CAPACITY, perInterval: PER_INTERVAL, intervalSeconds: INTERVAL_MS / 1000,
        requests, outcome,
        waitSeconds: { p50: percentile(waited, 0.5) / 1000, max: waited.at(-1) / 1000 },
        largestEntrance: largestEntrance(MODE === 'queue' ? [...enteredTimes.values()] : entered.map((p) => p.enteredAt)),
        maxInside: MODE === 'queue' ? largest(samples.map((s) => s.inside)) : mostInside(persons),
        maxConnectionWaiting: largest(samples.map((s) => s.connectionWaiting)),
        maxBusyThreads: largest(samples.map((s) => s.busyThreads)),
        reserveRps: { max: largest(seconds), later: Math.round(seconds.slice(75).reduce((a, b) => a + b, 0) / Math.max(1, seconds.length - 75)) },
        cpu: readCpu(env.STATS_FILE),
        generatorDelayMs: largest(results.map((result) => result.delayMs)),
        samples, reserveRpsBySecond: seconds,
    };
}

function print(result) {
    const ms = (value) => (value === undefined ? '-' : value < 10 ? value.toFixed(1) : Math.round(value).toLocaleString());
    const failures = [];

    const rule = `(정원 ${result.capacity}명, ${result.intervalSeconds}초마다 ${result.perInterval}명)`;
    console.log(`\n${{ queue: `대기열 있음 ${rule}`, gate: `입장 규칙만 ${rule}`, direct: '제한 없음' }[MODE]} | ${PEOPLE.toLocaleString()}명, ${ZONES * 200}석, ${DURATION_MS / 1000}초${WHOLE ? ', 모든 좌석 조회' : ''}${REFRESH ? ', 오픈 순간 새로고침' : ''}${result.cold ? ', 배포 직후' : ''}`);
    console.log('요청 | 건수 | 오류 | 중앙값 | p99 처음 30초 | p99 그 뒤 | 최대 (ms)');
    for (const [name, r] of Object.entries(result.requests)) {
        console.log(`${name} | ${r.count.toLocaleString()} | ${r.errors.toLocaleString()} | ${ms(r.p50)} | ${ms(r.p99Opening)} | ${ms(r.p99Later)} | ${ms(r.max)}${r.conflicts ? ` | 이미 선택된 좌석 ${r.conflicts.toLocaleString()}건` : ''}`);
        if (r.errors) failures.push(`${name} 오류 ${r.errors.toLocaleString()}건(응답 없음 ${r.timeouts.toLocaleString()}건)`);
        const slowest = Math.max(r.p99Opening ?? 0, r.p99Later ?? 0);
        if (SLO_MS[name] && slowest > SLO_MS[name]) failures.push(`${name} p99 ${ms(slowest)}ms > ${SLO_MS[name]}ms`);
    }
    console.log(`사람: ${Object.entries(result.outcome).map(([name, count]) => `${name} ${count.toLocaleString()}`).join(', ')}`);
    console.log(`입장: 한 주기 최대 ${result.largestEntrance.toLocaleString()}명, 동시에 안에 있던 사람 최대 ${result.maxInside.toLocaleString()}명`);
    if (MODE !== 'direct') {
        console.log(`기다린 시간: 중앙값 ${ms(result.waitSeconds.p50)}초, 최대 ${ms(result.waitSeconds.max)}초 (들어온 사람 기준)`);
        if (result.largestEntrance > result.perInterval) failures.push(`한 주기에 ${result.largestEntrance}명 입장`);
        if (result.maxInside > result.capacity) failures.push(`동시에 ${result.maxInside}명 입장`);
    }
    const served = result.reserveRpsBySecond.reduce((a, b) => a + b, 0), cpuMs = (result.cpu.reserve?.average ?? NaN) / 100 * DURATION_MS;
    console.log(`예약 서버: 초당 요청 최대 ${result.reserveRps.max}건, 75초 뒤 평균 ${result.reserveRps.later}건, 요청 한 건에 쓴 CPU ${ms(cpuMs / served)}ms, DB 연결을 기다린 요청 최대 ${result.maxConnectionWaiting}건, 사용 중 스레드 최대 ${result.maxBusyThreads}개`);
    console.log(`CPU 평균/최대(%): ${Object.entries(result.cpu).filter(([, c]) => c.max >= 10).map(([name, c]) => `${name} ${c.average}/${c.max}`).join(', ')}`);
    console.log(`JIT 컴파일(초): 예약 서버 ${result.compiledSeconds[0]}, 대기열 서버 ${result.compiledSeconds.slice(1).join(', ')} | 생성기 지연 p99 ${ms(result.generatorDelayMs)}ms`);
    // 생성기가 밀리면 서버가 아니라 생성기의 지연을 재게 되므로 결과로 쓰지 않는다
    if (result.generatorDelayMs > 50) failures.push('생성기가 밀려 측정 무효');
    console.log(`판정: ${failures.length ? `기준 초과 (${failures.join(', ')})` : '통과'}`);
}

if (process.send) {
    await runWorker(Number(process.argv[2]));
} else {
    const compiledBefore = await compiledMs();
    T0 = Date.now() + 3000;
    const results = [], samples = [];
    const workers = Array.from({ length: WORKERS }, (_, worker) => new Promise((resolve, reject) => {
        const child = fork(process.argv[1], [String(worker)], { env: { ...env, T0: String(T0) }, serialization: 'advanced' });
        child.on('message', (result) => results.push(result));
        child.on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`작업 프로세스 종료 코드 ${code}`))));
    }));
    const timer = setInterval(async () => { if (Date.now() >= T0) samples.push(await sampleServer()); }, 1000);
    await Promise.all(workers);
    clearInterval(timer);

    const compiledAfter = await compiledMs();
    const compiledSeconds = compiledAfter.map((ms, server) => Math.round((ms - compiledBefore[server]) / 1000));
    if (WARMUP) {
        const enough = compiledSeconds.every((seconds) => seconds < 10);
        console.log(`예열 ${DURATION_MS / 1000}초 가운데 JIT 컴파일(초): 예약 서버 ${compiledSeconds[0]}, 대기열 서버 ${compiledSeconds.slice(1).join(', ')} → ${enough ? '예열 끝' : '한 번 더 예열합니다'}`);
        process.exit(enough ? 0 : 1);
    }

    const result = { ...summarize(results, samples), compiledSeconds };
    if (env.RESULT_FILE) fs.writeFileSync(env.RESULT_FILE, JSON.stringify(result));
    print(result);
    process.exit(0);
}
