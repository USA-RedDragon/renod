const { spawn } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const fs = require('node:fs');
const { tmpdir, constants } = require('node:os');
const { join, relative } = require('node:path');

const rateLimitExitCode = 75;
const env = { ...process.env, RENOVATE_EXIT_CODE_FOR_ERRORS: 'true' };
const normalized = (path) => path === path.toLowerCase().trim();
let directory;
let log;
try {
  const candidate = join(tmpdir(), 'renovate-worker-' + randomUUID());
  const file = join(candidate, 'worker.jsonl');
  // Renovate lowercases LOG_FILE, including the path.
  const logPath = normalized(file) ? file : relative(process.cwd(), file);
  if (normalized(logPath)) {
    fs.mkdirSync(candidate, { mode: 0o700 });
    directory = candidate;
    fs.writeFileSync(file, '', { flag: 'wx', mode: 0o600 });
    log = file;
    env.RENOVATE_LOG_FILE = logPath;
    env.RENOVATE_LOG_FILE_FORMAT = 'json';
    env.RENOVATE_LOG_FILE_LEVEL = 'info';
  }
} catch {
  // If the private log is unavailable, keep Renovate's own exit status.
}
if (!log) console.error('renod: private log unavailable; rate-limit retries disabled for this run');

function rateLimited() {
  if (!log || !env.RENOVATE_REPOSITORIES) return false;
  // Bound the memory used to inspect a failed run's log.
  if (fs.statSync(log).size > 8 * 1024 * 1024) return false;
  const text = new TextDecoder('utf-8', { fatal: true }).decode(fs.readFileSync(log));
  if (!text.endsWith('\n')) return false;
  let finished;
  for (const line of text.slice(0, -1).split('\n')) {
    const record = JSON.parse(line);
    if (!record || typeof record !== 'object' || Array.isArray(record)) return false;
    if (record.msg !== 'Repository finished') continue;
    if (finished) return false;
    finished = record;
  }
  return finished?.repository === env.RENOVATE_REPOSITORIES &&
    finished.result === 'rate-limit-exceeded' && finished.exitCode === 4;
}

// The local runner already owns the process group and its deadline.
const args = process.argv.slice(1);
const inheritedGroup = args[0] === '--inherit-worker-group';
if (inheritedGroup) args.shift();
const [command = 'renovate', ...workerArgs] = args;
const worker = spawn(command, workerArgs, { env, stdio: 'inherit', detached: !inheritedGroup });
let interrupted = false;
const handlers = new Map(['SIGTERM', 'SIGINT'].map((signal) => [signal, () => {
  interrupted = true;
  if (!inheritedGroup && worker.pid) {
    try { process.kill(-worker.pid, signal); } catch (error) {
      if (error.code !== 'ESRCH') throw error;
    }
  }
}]));
for (const [signal, handler] of handlers) process.on(signal, handler);
let launchError;
worker.on('error', (error) => { launchError = error; });
worker.on('close', (code, signal) => {
  let status = launchError ? (launchError.code === 'ENOENT' ? 127 : 126) : code;
  // Only the wrapper can report the reserved retry status.
  if (status === rateLimitExitCode) status = 4;
  try {
    if (code === 4 && !interrupted && rateLimited()) status = rateLimitExitCode;
  } catch {
    // Malformed or unreadable logs are not enough to classify the failure.
  } finally {
    if (directory) {
      try {
        fs.rmSync(directory, { recursive: true, force: true });
      } catch {
        if (status === rateLimitExitCode) status = code;
        if (log) console.error('renod: private log cleanup failed; rate-limit retries disabled for this run');
      }
    }
  }
  for (const [name, handler] of handlers) process.removeListener(name, handler);
  if (signal) {
    process.exitCode = 128 + constants.signals[signal];
    process.kill(process.pid, signal);
  } else {
    process.exitCode = status;
  }
});
