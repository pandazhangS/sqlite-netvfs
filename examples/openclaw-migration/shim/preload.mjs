// OpenClaw hot-DB shim: redirects SQLite database files under
// OPENCLAW_STATE_DIR to the same relative path under OPENCLAW_HOT_DB_DIR.
//
// Run through NODE_OPTIONS=--import=file:///.../preload.mjs. Node applies
// NODE_OPTIONS to the main thread, worker threads, and child processes, so
// every database open and file-identity check gets the same prefix rewrite.
// OPENCLAW_STATE_DIR is left untouched for skills, cron, and configuration
// files, which stay on the original volume.
import childProcess from 'node:child_process';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import Module, { registerHooks, syncBuiltinESMExports } from 'node:module';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import workerThreads from 'node:worker_threads';
const { threadId, isMainThread } = workerThreads;

const KEY = Symbol.for('sqlite-netvfs.openclawHotDbShim');
const LOG = (process.env.OPENCLAW_HOT_DB_LOG || '').trim();
const STATE_DIR = (process.env.OPENCLAW_STATE_DIR || '').trim();
const HOT_DB_DIR = (process.env.OPENCLAW_HOT_DB_DIR || '').trim();
const ENABLED = Boolean(STATE_DIR && HOT_DB_DIR);
const STATE_ROOT = ENABLED ? path.resolve(STATE_DIR) : '';
const HOT_ROOT = ENABLED ? path.resolve(HOT_DB_DIR) : '';
// OpenClaw's artifact-preserving read workers relaunch with OPENCLAW_STATE_DIR
// pointed at a cache sandbox while still touching database paths under the
// real state dir. OPENCLAW_HOT_DB_SOURCE_DIRS lists those logical roots
// (comma-separated) so the shim can keep mapping their SQLite files.
const EXTRA_SOURCE_DIRS = (process.env.OPENCLAW_HOT_DB_SOURCE_DIRS || '')
  .split(',')
  .map((entry) => entry.trim())
  .filter(Boolean);
const SOURCE_ROOTS = ENABLED
  ? [...new Set([STATE_ROOT, ...EXTRA_SOURCE_DIRS.map((dir) => path.resolve(dir))])]
  : [];
const DB_ARTIFACT = /\.(?:sqlite3?|db)(?:-(?:wal|shm|journal))?$/i;

// Capture raw fs functions before any wrapping so canonical paths can be
// resolved without recursively entering the shim.
const rawRealpathSync = fs.realpathSync;
const rawRealpathNativeSync = fs.realpathSync.native;
const rawRealpath = fs.realpath;
const rawRealpathNative = fs.realpath.native;
const rawRealpathPromise = fsp.realpath;
const rawStatSync = fs.statSync;
const rawMkdirSync = fs.mkdirSync;

function logEvent(event, fields = {}) {
  if (!LOG) return;
  try {
    const line = JSON.stringify({
      ts: new Date().toISOString(),
      event,
      pid: process.pid,
      tid: threadId,
      main: isMainThread,
      ...fields,
    });
    fs.appendFileSync(LOG, `${line}\n`);
  } catch {}
}

function fileUrlToDiskPath(url) {
  if (url.protocol !== 'file:') return null;
  try {
    const clean = new URL(url.href);
    clean.search = '';
    clean.hash = '';
    return fileURLToPath(clean);
  } catch {
    return null;
  }
}

function toDiskPath(value) {
  if (value instanceof URL) return fileUrlToDiskPath(value);
  if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8');
  if (typeof value !== 'string') return null;
  if (value.startsWith('file:')) {
    try {
      return fileUrlToDiskPath(new URL(value));
    } catch {
      return null;
    }
  }
  return value;
}

function mapDiskPath(diskPath, databaseOnly) {
  if (!diskPath || diskPath === ':memory:') return null;
  if (diskPath === HOT_ROOT || diskPath.startsWith(HOT_ROOT + path.sep)) return null;
  const resolved = path.resolve(diskPath);
  if (resolved === HOT_ROOT || resolved.startsWith(HOT_ROOT + path.sep)) return null;
  const sourceRoot = SOURCE_ROOTS.find((root) => resolved !== root && resolved.startsWith(root + path.sep));
  if (!sourceRoot) return null;
  // Only database artifacts move to the hot root. Directories, config, locks,
  // and every other non-database path stay on the original volume so file
  // identity checks never see a path switch volumes when a hot parent appears.
  if (databaseOnly && !DB_ARTIFACT.test(resolved)) return null;
  return path.join(HOT_ROOT, path.relative(sourceRoot, resolved));
}

// Map a path-like argument (string, file: URL, or Buffer) while preserving
// the argument type and any file: URI query (for example ?mode=rw).
function mapPathValue(value, { databaseOnly }) {
  const disk = toDiskPath(value);
  if (disk === null) return { mapped: false, value };
  const mappedDisk = mapDiskPath(disk, databaseOnly);
  if (!mappedDisk) return { mapped: false, value };
  const pvcDisk = path.resolve(disk);
  if (value instanceof URL) {
    const mappedUrl = pathToFileURL(mappedDisk);
    mappedUrl.search = value.search;
    mappedUrl.hash = value.hash;
    return { mapped: true, value: mappedUrl, disk: mappedDisk, pvcDisk };
  }
  if (value instanceof Uint8Array) {
    return { mapped: true, value: Buffer.from(mappedDisk), disk: mappedDisk, pvcDisk };
  }
  if (typeof value === 'string' && value.startsWith('file:')) {
    const original = new URL(value);
    const mappedUrl = pathToFileURL(mappedDisk);
    mappedUrl.search = original.search;
    mappedUrl.hash = original.hash;
    return { mapped: true, value: mappedUrl.href, disk: mappedDisk, pvcDisk };
  }
  return { mapped: true, value: mappedDisk, disk: mappedDisk, pvcDisk };
}

function ensureDirectory(directory) {
  try {
    rawMkdirSync(directory, { recursive: true });
  } catch {}
}

function existsRaw(target) {
  try {
    rawStatSync(target);
    return true;
  } catch {
    return false;
  }
}

// Realpath for a redirected database must stay on the logical PVC path:
// OpenClaw records canonicalPath in its database identity records and compares
// it across calls. Returning /hot/... makes identity flip when a database or a
// sibling database appears on the hot volume.
function canonicalPvcPath(pvcDisk) {
  const absolute = path.resolve(pvcDisk);
  const missing = [];
  let cursor = absolute;
  for (;;) {
    try {
      const real = rawRealpathNativeSync
        ? rawRealpathNativeSync(cursor)
        : rawRealpathSync(cursor);
      if (missing.length === 0) return real;
      return path.join(real, ...missing.toReversed());
    } catch (error) {
      const code = error && error.code;
      if (code !== 'ENOENT' && code !== 'ENOTDIR') return absolute;
      const parent = path.dirname(cursor);
      if (parent === cursor) return absolute;
      missing.push(path.basename(cursor));
      cursor = parent;
    }
  }
}

function encodeRealpathResult(canonical, options) {
  const encoding = typeof options === 'string' ? options : options && options.encoding;
  return encoding === 'buffer' ? Buffer.from(canonical) : canonical;
}

function makeRealpathSync(rawFunction) {
  return function realpathSyncShim(value, options) {
    const mapped = mapPathValue(value, { databaseOnly: true });
    if (!mapped.mapped) return rawFunction.call(this, value, options);
    if (existsRaw(mapped.disk)) return encodeRealpathResult(canonicalPvcPath(mapped.pvcDisk), options);
    // Missing hot target: use the original realpath on the logical PVC path so
    // callers still see normal ENOENT behavior for missing entries.
    return rawFunction.call(this, mapped.pvcDisk, options);
  };
}

function makeRealpathCallback(rawFunction) {
  return function realpathShim(value, options, callback) {
    if (typeof options === 'function') {
      callback = options;
      options = undefined;
    }
    const mapped = mapPathValue(value, { databaseOnly: true });
    if (!mapped.mapped) return rawFunction.call(this, value, options, callback);
    if (existsRaw(mapped.disk)) {
      const result = encodeRealpathResult(canonicalPvcPath(mapped.pvcDisk), options);
      process.nextTick(callback, null, result);
      return;
    }
    return rawFunction.call(this, mapped.pvcDisk, options, callback);
  };
}

function realpathPromiseShim(value, options) {
  const mapped = mapPathValue(value, { databaseOnly: true });
  if (!mapped.mapped) return rawRealpathPromise.call(fsp, value, options);
  if (existsRaw(mapped.disk)) {
    return Promise.resolve(encodeRealpathResult(canonicalPvcPath(mapped.pvcDisk), options));
  }
  return rawRealpathPromise.call(fsp, mapped.pvcDisk, options);
}

const realpathSyncShim = makeRealpathSync(rawRealpathSync);
const realpathNativeSyncShim = rawRealpathNativeSync
  ? makeRealpathSync(rawRealpathNativeSync)
  : realpathSyncShim;
realpathSyncShim.native = realpathNativeSyncShim;

const realpathCallbackShim = makeRealpathCallback(rawRealpath);
const realpathNativeCallbackShim = rawRealpathNative
  ? makeRealpathCallback(rawRealpathNative)
  : realpathCallbackShim;
realpathCallbackShim.native = realpathNativeCallbackShim;

function wrapPathArgument(fsObject, name) {
  const original = fsObject[name];
  if (typeof original !== 'function') return;
  const wrapped = function (...args) {
    const mapped = mapPathValue(args[0], { databaseOnly: true });
    if (mapped.mapped) args[0] = mapped.value;
    return original.apply(this, args);
  };
  if (original.native) wrapped.native = original.native;
  Object.defineProperty(wrapped, 'name', { value: original.name, configurable: true });
  fsObject[name] = wrapped;
}

// Rename/copy act as one unit: when either side is a SQLite artifact, the
// other side also moves if it is inside STATE_ROOT, so a database rename to a
// non-artifact name (for example a quarantine suffix) stays on the same
// volume. Non-database paths outside STATE_ROOT are never rewritten.
function wrapPairArgument(fsObject, name) {
  const original = fsObject[name];
  if (typeof original !== 'function') return;
  const wrapped = function (source, destination, ...rest) {
    const srcMapped = mapPathValue(source, { databaseOnly: true });
    const dstMapped = mapPathValue(destination, { databaseOnly: true });
    let srcResult = srcMapped;
    let dstResult = dstMapped;
    if (srcMapped.mapped || dstMapped.mapped) {
      if (!srcMapped.mapped) srcResult = mapPathValue(source, { databaseOnly: false });
      if (!dstMapped.mapped) dstResult = mapPathValue(destination, { databaseOnly: false });
    }
    if (srcResult.mapped && srcResult.disk) ensureDirectory(path.dirname(srcResult.disk));
    if (dstResult.mapped && dstResult.disk) ensureDirectory(path.dirname(dstResult.disk));
    return original.call(
      this,
      srcResult.mapped ? srcResult.value : source,
      dstResult.mapped ? dstResult.value : destination,
      ...rest,
    );
  };
  Object.defineProperty(wrapped, 'name', { value: original.name, configurable: true });
  fsObject[name] = wrapped;
}

function installFsRedirect() {
  for (const name of [
    'statSync', 'lstatSync', 'statfsSync', 'accessSync', 'existsSync',
    'openSync', 'readFileSync', 'unlinkSync', 'rmSync', 'chmodSync',
    'truncateSync', 'utimesSync', 'createReadStream', 'createWriteStream',
  ]) {
    wrapPathArgument(fs, name);
  }
  // mkdir stays on the original volume: OpenClaw creates the state/tmp
  // directory tree on the PVC, while DatabaseSync creates hot DB parents.
  for (const name of [
    'stat', 'lstat', 'statfs', 'access', 'open', 'readFile', 'unlink',
    'rm', 'chmod', 'truncate', 'utimes',
  ]) {
    wrapPathArgument(fs, name);
    wrapPathArgument(fsp, name);
  }
  wrapPairArgument(fs, 'renameSync');
  wrapPairArgument(fs, 'copyFileSync');
  wrapPairArgument(fs, 'rename');
  wrapPairArgument(fs, 'copyFile');
  wrapPairArgument(fsp, 'rename');
  wrapPairArgument(fsp, 'copyFile');

  fs.realpathSync = realpathSyncShim;
  fs.realpathSync.native = realpathNativeSyncShim;
  fs.realpath = realpathCallbackShim;
  fs.realpath.native = realpathNativeCallbackShim;
  fsp.realpath = realpathPromiseShim;
  syncBuiltinESMExports();
}

const SHIM_FLAG = `--import=${new URL('./preload.mjs', import.meta.url).href}`;
const SHIM_ENV_KEYS = [
  'OPENCLAW_STATE_DIR',
  'OPENCLAW_HOT_DB_DIR',
  'OPENCLAW_HOT_DB_LOG',
  'OPENCLAW_HOT_DB_SOURCE_DIRS',
];

// OpenClaw spawns short-lived helpers (SQLite read-only workers, update
// workers, heartbeat workers) with a custom env that drops NODE_OPTIONS.
// Carry the shim variables and the --import flag into every such env.
function mergeChildEnv(incoming) {
  const env = incoming === undefined ? { ...process.env } : { ...incoming };
  for (const key of SHIM_ENV_KEYS) {
    if (env[key] === undefined && process.env[key] !== undefined) env[key] = process.env[key];
  }
  if (env.OPENCLAW_HOT_DB_SOURCE_DIRS === undefined && SOURCE_ROOTS.length > 0) {
    env.OPENCLAW_HOT_DB_SOURCE_DIRS = SOURCE_ROOTS.join(',');
  }
  const existing = env.NODE_OPTIONS || '';
  if (!existing.includes(SHIM_FLAG)) env.NODE_OPTIONS = existing ? `${existing} ${SHIM_FLAG}` : SHIM_FLAG;
  return env;
}

function installWorkerEnvCarry() {
  const NativeWorker = workerThreads.Worker;
  if (typeof NativeWorker !== 'function') return;
  function mergeWorkerEnv(options) {
    const opts = { ...(options || {}) };
    opts.env = mergeChildEnv(opts.env === undefined ? process.env : opts.env);
    // Worker execArgv replaces NODE_OPTIONS for that thread's module loader;
    // carry the same preload explicitly so a custom env cannot drop it.
    const execArgv = Array.isArray(opts.execArgv) ? [...opts.execArgv] : [...process.execArgv];
    if (!execArgv.some((arg) => arg === SHIM_FLAG)) execArgv.push(SHIM_FLAG);
    opts.execArgv = execArgv;
    return opts;
  }
  function ShimWorker(script, options) {
    if (!new.target) throw new TypeError("Class constructor Worker cannot be invoked without 'new'");
    return new NativeWorker(script, mergeWorkerEnv(options));
  }
  ShimWorker.prototype = NativeWorker.prototype;
  Object.setPrototypeOf(ShimWorker, NativeWorker);
  Object.defineProperty(ShimWorker, 'name', { value: 'Worker', configurable: true });
  workerThreads.Worker = ShimWorker;
  syncBuiltinESMExports();
}

// child_process env is separate from worker_threads: OpenClaw's read-only
// SQLite inspector runs as a spawned Node child with a custom env, so it
// needs the same shim variables and --import carry.
function mergeChildEnvObject(options) {
  const opts = { ...(options || {}) };
  opts.env = mergeChildEnv(opts.env);
  return opts;
}

function installChildProcessEnvCarry() {
  const wrapAsync = (name) => {
    const original = childProcess[name];
    if (typeof original !== 'function') return;
    const wrapped = function (command, second, third, fourth) {
      if (typeof second === 'string' || Array.isArray(second)) {
        let options = third;
        let callback = fourth;
        if (typeof options === 'function') {
          callback = options;
          options = undefined;
        }
        const merged = mergeChildEnvObject(options);
        if (typeof callback === 'function') return original.call(this, command, second, merged, callback);
        return original.call(this, command, second, merged);
      }
      let options = second;
      let callback = third;
      if (typeof options === 'function') {
        callback = options;
        options = undefined;
      }
      const merged = mergeChildEnvObject(options);
      if (typeof callback === 'function') return original.call(this, command, merged, callback);
      return original.call(this, command, merged);
    };
    Object.defineProperty(wrapped, 'name', { value: original.name, configurable: true });
    childProcess[name] = wrapped;
  };
  for (const name of ['spawn', 'execFile', 'exec', 'fork']) wrapAsync(name);

  const wrapSync = (name) => {
    const original = childProcess[name];
    if (typeof original !== 'function') return;
    const wrapped = function (command, second, third) {
      if (typeof second === 'string' || Array.isArray(second)) {
        return original.call(this, command, second, mergeChildEnvObject(third));
      }
      return original.call(this, command, mergeChildEnvObject(second));
    };
    Object.defineProperty(wrapped, 'name', { value: original.name, configurable: true });
    childProcess[name] = wrapped;
  };
  for (const name of ['spawnSync', 'execFileSync', 'execSync']) wrapSync(name);
  syncBuiltinESMExports();
}

function install() {
  const real = process.getBuiltinModule('node:sqlite');
  const existing = globalThis[KEY];
  if (!real) {
    logEvent('preload', { enabled: false, reason: 'node:sqlite unavailable' });
    return;
  }
  if (!ENABLED) {
    logEvent('preload', { enabled: false, reason: 'OPENCLAW_STATE_DIR or OPENCLAW_HOT_DB_DIR missing' });
    return;
  }
  if (existing?.patched) {
    logEvent('preload', { enabled: true, duplicate: true, stateDir: STATE_ROOT, hotDbDir: HOT_ROOT });
    return;
  }

  const RealDatabaseSync = real.DatabaseSync;

  function DatabaseSync(pathArg, options) {
    if (!new.target) {
      throw new TypeError("Class constructor DatabaseSync cannot be invoked without 'new'");
    }
    const result = mapPathValue(pathArg, { databaseOnly: false });
    const readOnly = Boolean(options && options.readOnly);
    if (result.mapped) {
      try {
        rawMkdirSync(path.dirname(result.disk), { recursive: true });
      } catch (error) {
        logEvent('mkdir_failed', { dir: path.dirname(result.disk), error: String(error?.message || error) });
      }
      logEvent('map', { from: result.pvcDisk, to: result.disk, readOnly });
    } else {
      logEvent('native', {
        path: typeof pathArg === 'string' ? pathArg : String(pathArg),
        readOnly,
      });
    }
    if (arguments.length <= 1 || options === undefined) return new RealDatabaseSync(result.value);
    return new RealDatabaseSync(result.value, options);
  }
  DatabaseSync.prototype = RealDatabaseSync.prototype;
  Object.defineProperty(DatabaseSync, 'name', { value: 'DatabaseSync', configurable: true });
  Object.defineProperty(DatabaseSync, 'length', { value: RealDatabaseSync.length, configurable: true });

  const patched = {};
  for (const key of Object.keys(real)) patched[key] = real[key];
  patched.DatabaseSync = DatabaseSync;
  Object.defineProperty(patched, 'default', { value: patched, enumerable: false });

  globalThis[KEY] = { real, patched, DatabaseSync };
  logEvent('preload', { enabled: true, stateDir: STATE_ROOT, hotDbDir: HOT_ROOT });

  const shimUrl = new URL('./sqlite-shim.mjs', import.meta.url).href;
  registerHooks({
    resolve(specifier, context, nextResolve) {
      if (specifier === 'node:sqlite') return { url: shimUrl, shortCircuit: true };
      return nextResolve(specifier, context);
    },
  });

  const originalLoad = Module._load;
  Module._load = function load(request, parent, isMain) {
    if (request === 'node:sqlite') return patched;
    return originalLoad.apply(this, arguments);
  };

  const originalGetBuiltinModule = process.getBuiltinModule;
  process.getBuiltinModule = function getBuiltinModule(id) {
    if (id === 'node:sqlite') return patched;
    return originalGetBuiltinModule.apply(this, arguments);
  };

  installFsRedirect();
  installWorkerEnvCarry();
  installChildProcessEnvCarry();
}

install();
