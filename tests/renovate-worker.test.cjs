const assert = require('node:assert/strict');
const { spawn, spawnSync, execFileSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { once } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { test } = require('node:test');

const manifest = path.join(__dirname, '..', 'job.example.yaml');
const { command, args, env } = JSON.parse(execFileSync('yq', [
  '-o=json', '.spec.template.spec.containers[] | select(.name == "renovate")', manifest,
]));
assert.equal(command, undefined, 'retain the image entrypoint');
const entrypoint = process.env.RENOVATE_TEST_ENTRYPOINT;
const argv = [...(entrypoint ? [entrypoint, '--'] : []), ...(args ?? ['renovate'])];
const repo = 'example-org/example-repo';
const finished = { msg: 'Repository finished', repository: repo, result: 'rate-limit-exceeded', exitCode: 4 };
const line = (event) => JSON.stringify(event) + '\n';
const worker = `#!${process.execPath}
const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');
const { privateLog, stdout, signal, exit } = JSON.parse(process.env.EXAMPLE_SCENARIO);
const logEnv = (key) => (process.env['RENOVATE_' + key] || process.env[key])?.toLowerCase().trim();
const file = logEnv('LOG_FILE');
if (file) {
  if (logEnv('LOG_FILE_FORMAT') !== 'json' || logEnv('LOG_FILE_LEVEL') !== 'info' ||
      (fs.statSync(path.dirname(file)).mode & 0o777) !== 0o700 ||
      (fs.statSync(file).mode & 0o777) !== 0o600) process.exit(99);
  if (privateLog !== undefined) fs.appendFileSync(file, privateLog);
}
process.stdout.write(stdout ?? '{"msg":"stdout from Renovate"}\\n');
process.stderr.write('stderr from Renovate\\n');
if (signal) {
  const leaf = spawn(process.execPath, ['-e', \
    'process.stdout.write("ready " + process.pid + "\\\\n"); setInterval(() => {}, 1000)'],
    { stdio: ['ignore', 'inherit', 'inherit'] });
  const onSignal = () => {
    process.stderr.write('worker received ' + signal + '\\n');
    leaf.on('exit', () => {
      process.removeListener(signal, onSignal);
      process.kill(process.pid, signal);
    });
  };
  process.on(signal, onSignal);
  process.stdout.write('worker ' + process.pid + '\\n');
} else {
  process.exitCode = exit;
}
`;

function fixture(t, scenario, repository = repo) {
  const prefix = scenario.uppercase ? 'Renovate-Worker-Test-' : 'renovate-worker-test-';
  const root = path.join(os.tmpdir(), prefix + randomUUID());
  fs.mkdirSync(root, { mode: 0o700 });
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  fs.writeFileSync(path.join(root, 'renovate'), worker, { mode: 0o700 });
  const split = scenario.uppercase === 'attempt' || scenario.uppercase === 'unavoidable';
  const cwd = split ? path.join(root, 'work') : root;
  const temp = split ? path.join(root, scenario.uppercase === 'unavoidable' ? 'Tmp' : 'tmp') : root;
  if (split) {
    fs.mkdirSync(cwd);
    fs.mkdirSync(temp);
  }
  return {
    root,
    temp,
    options: {
      cwd,
      env: {
        ...process.env,
        ...Object.fromEntries(env.map(({ name, value }) => [name, value])),
        PATH: root + path.delimiter + process.env.PATH,
        TMPDIR: temp,
        RENOVATE_REPOSITORIES: repository,
        LOG_FILE: '',
        EXAMPLE_SCENARIO: JSON.stringify(scenario),
      },
    },
  };
}

function run(t, scenario, repository) {
  const { root, temp, options } = fixture(t, scenario, repository);
  const result = spawnSync(argv[0], argv.slice(1), { ...options, encoding: 'utf8', timeout: 5000 });
  assert.ifError(result.error);
  assert.equal(result.signal, null);
  assert.deepEqual(fs.readdirSync(temp), root === temp ? ['renovate'] : [], 'remove the private log directory');
  return result;
}

test('maps exactly one terminal rate-limit record for the expected repository', (t) => {
  const result = run(t, {
    exit: 4,
    privateLog: line({ msg: 'Repository started', repository: repo }) + line(finished) + line({ msg: 'Renovate finished' }),
  });
  assert.equal(result.status, 75);
  assert.equal(result.stdout, '{"msg":"stdout from Renovate"}\n');
  assert.equal(result.stderr, 'stderr from Renovate\n');
});

for (const uppercase of ['parent', 'attempt']) {
  test(`classifies using a relative log path with uppercase ${uppercase}`, (t) => {
    assert.equal(run(t, { uppercase, exit: 4, privateLog: line(finished) }).status, 75);
  });
}

test('warns once and preserves exit 4 when the relative path needs uppercase', (t) => {
  const result = run(t, { uppercase: 'unavoidable', exit: 4, privateLog: line(finished) });
  assert.equal(result.status, 4);
  assert.equal(result.stderr.match(/rate-limit retries disabled/g)?.length, 1);
});

for (const code of [0, 1, 2, 3, 5, 6, 7, 8]) {
  test(`preserves actual exit ${code} even with a rate-limit record`, (t) => {
    assert.equal(run(t, { exit: code, privateLog: line(finished) }).status, code);
  });
}

for (const [name, privateLog, stdout, repository] of [
  ['authentication failure', line({ ...finished, result: 'authentication-error' })],
  ['wrong repository', line({ ...finished, repository: 'example-org/other-repo' })],
  ['missing expected repository', line(finished), undefined, ''],
  ['wrong terminal message', line({ ...finished, msg: 'Repository started' })],
  ['wrong terminal exit code', line({ ...finished, exitCode: 5 })],
  ['string terminal exit code', line({ ...finished, exitCode: '4' })],
  ['missing private record even with matching stdout', undefined, line(finished)],
  ['truncated terminal record', line(finished).slice(0, -2)],
  ['unterminated record even when JSON parses', JSON.stringify(finished)],
  ['malformed neighboring log record', line(finished) + '{bad JSON}\n'],
  ['non-object neighboring log record', line(finished) + 'null\n'],
  ['duplicate terminal record', line(finished) + line(finished)],
  ['conflicting terminal record', line(finished) + line({ ...finished, result: 'authentication-error' })],
  ['additional repository terminal record', line(finished) + line({ ...finished, repository: 'example-org/other-repo' })],
]) {
  test(`preserves actual exit 4 for ${name}`, (t) => {
    const result = run(t, { exit: 4, privateLog, stdout }, repository);
    assert.equal(result.status, 4);
    if (stdout) assert.equal(result.stdout, stdout);
  });
}

for (const [signal, group] of [['SIGTERM', false], ['SIGINT', false], ['SIGTERM', true], ['SIGINT', true]]) {
  test(group ? `inherits the local supervisor's group for ${signal}` : `forwards ${signal} to the worker process group and preserves signal exit`, async (t) => {
    const { root, options } = fixture(t, { signal, privateLog: line(finished) });
    const cmd = group ? [...args, '--', '--inherit-worker-group'] : argv;
    const child = spawn(cmd[0], cmd.slice(1), { ...options, detached: group, stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    let delivered = false;
    let workerGroup;
    const getPid = (label) => Number(stdout.match(new RegExp(`^${label} (\\d+)$`, 'm'))?.[1]);
    const watchdog = setTimeout(() => {
      for (const pid of [getPid('ready'), getPid('worker'), child.pid]) {
        if (pid) {
          try { process.kill(pid, 'SIGKILL'); } catch (error) {
            if (error.code !== 'ESRCH') throw error;
          }
        }
      }
    }, 5000);
    t.after(() => clearTimeout(watchdog));
    child.stderr.setEncoding('utf8').on('data', (data) => { stderr += data; });
    child.stdout.setEncoding('utf8').on('data', (data) => {
      stdout += data;
      if (!delivered && getPid('ready') && getPid('worker')) {
        delivered = true;
        if (group) {
          workerGroup = Number(execFileSync('ps', ['-o', 'pgid=', '-p', String(getPid('worker'))], { encoding: 'utf8' }).trim());
        }
        if (workerGroup === child.pid) process.kill(-child.pid, signal);
        else child.kill(signal);
      }
    });
    const expected = !group && entrypoint ? [128 + os.constants.signals[signal], null] : [null, signal];
    assert.deepEqual(await once(child, 'close'), expected, stderr);
    const deliveries = stderr.split('\n').filter((message) => message === `worker received ${signal}`);
    assert.deepEqual(deliveries, [`worker received ${signal}`]);
    if (group) assert.equal(workerGroup, child.pid, 'worker escaped the supervisor group');
    for (const pid of [getPid('ready'), getPid('worker')]) {
      assert.ok(pid);
      assert.throws(() => process.kill(pid, 0), { code: 'ESRCH' });
    }
    assert.deepEqual(fs.readdirSync(root), ['renovate']);
  });
}
