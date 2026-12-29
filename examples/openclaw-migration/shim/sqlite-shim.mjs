const store = globalThis[Symbol.for('sqlite-netvfs.openclawHotDbShim')];
const real = store?.real ?? process.getBuiltinModule('node:sqlite');

export const DatabaseSync = store?.DatabaseSync ?? real.DatabaseSync;
export const StatementSync = real.StatementSync;
export const Session = real.Session;
export const constants = real.constants;
export const backup = real.backup;

export default { DatabaseSync, StatementSync, Session, constants, backup };
