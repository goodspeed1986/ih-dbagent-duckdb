/**
 * logagent main module
 */

const util = require('util');
const client = require('./client');
const utils = require('./utils');

const tableNames = ['mainlog', 'pluginlog', 'devicelog', 'iseclog'];

module.exports = async function (channel, opt, logger) {
  const maxlogrecords = opt.maxlogrecords || 100000;

  try {
    opt.dbPath = opt.projectPath + '/logdb/logduck.db';
    opt.quack = false; // Отключаем Quack Server, чтобы не конфликтовать с основным dbagent

    await client.createPoolToDatabase(opt, logger);
    if (!client.pool) throw { message: 'Client creation Failed!' };

    for (const name of tableNames) {
      await client.query(getCreateTableStr(name));
    }

    await sendDBSize(); // Отправить статистику первый раз
    setInterval(() => sendDBSize(), 300000); // 300 сек = 5 мин

    // Проверить таблицу mainlog на дублирование записей
    checkTsidUnique('mainlog');

    channel.on('message', ({ id, type, query, payload }) => {
      if (type == 'write') return write(id, query, payload);
      if (type == 'read') return read(id, query);
      if (type == 'run') return run(id, query);
      if (type == 'settings') return del(payload);
    });

    process.on('SIGTERM', () => {
      logger.log('Received SIGTERM');
      processExit(0);
    });

    process.on('exit', () => {
      if (client && client.pool) client.pool.end();
    });
  } catch (err) {
    processExit(1, err);
  }

  async function checkTsidUnique(tableName) {
    try {
      const sql = `SELECT Count(tsid) AS count, tsid FROM ${tableName} GROUP BY tsid HAVING Count(tsid) > 1`;
      const result = await client.query(sql);

      if (result.length > 0) {
        logger.log('checkTsidUnique ' + tableName + ' result length = ' + result.length + ': ' + util.inspect(result));
      } else {
        logger.log('checkTsidUnique OK', 1);
      }
    } catch (err) {
      logger.log('ERROR: checkTsidUnique ' + util.inspect(err));
    }
  }

  /**
   * Надёжная вставка журналов через стандартный SQL INSERT с немедленной фиксацией транзакции
   * @param {String} id - request uuid
   * @param {Object} queryObj - { table }
   * @param {Array of Objects} payload - [{ dn, prop, ts, val }]
   */
  async function write(id, queryObj, payload) {
    const table = queryObj && queryObj.table ? queryObj.table : 'mainlog';
    const columns = getColumns(table);
    const values = utils.formValues(payload, columns);
    if (!values || !values.length) return;

    const values1 = values.map(i => `(${i})`).join(', ');
    const sql = `INSERT INTO ${table} (${columns.join(',')}) VALUES ${values1}`;
    logger.log('Write sql: ' + sql, 2);

    try {
      const res = await client.query(sql);
      logger.log('Write query id=' + id + ', changes=' + res.length, 2);
    } catch (err) {
      sendError(id, err);
    }
  }

  async function read(id, queryObj) {
    try {
      const sql = queryObj && queryObj.sql ? queryObj.sql : '';
      if (!sql) throw { message: 'Missing query.sql in read query: ' + util.inspect(queryObj) };
      logger.log('Read: ' + sql, 2);
      const result = await client.query(sql);
      logger.log('Result length = ' + result.length, 2);

      send({ id, query: queryObj, payload: result });
    } catch (err) {
      sendError(id, err);
    }
  }

  async function run(id, queryObj) {
    try {
      const sql = queryObj && queryObj.sql ? queryObj.sql : '';
      if (!sql) throw { message: 'Missing query.sql in run query: ' + util.inspect(queryObj) };

      const changes = await client.query(sql);
      logger.log(`${sql}  Row(s) affected: ${changes}`, 2);
    } catch (err) {
      sendError(id, err);
    }
  }

  // { devicelog: [{ level, days }, ..], pluginlog: { level, days } }
  async function del(payload) {
    if (!payload || !payload.rp || typeof payload.rp != 'object') return;
    let deletedAny = false;

    for (const name of Object.keys(payload.rp)) {
      if (tableNames.includes(name) && Array.isArray(payload.rp[name])) {
        const arr = payload.rp[name];
        for (const item of arr) {
          await deleteRecordsByLevel(name, item.days, item.level);
          deletedAny = true;
        }
      }
    }

    if (deletedAny) {
      try {
        await client.run('CHECKPOINT;');
      } catch (err) {
        logger.log('CHECKPOINT after del warning: ' + util.inspect(err), 1);
      }
    }
  }

  async function deleteRecordsByLevel(tableName, archDay, level) {
    if (!archDay || archDay <= 0) archDay = 1;
    const archDepth = archDay * 86400000;
    const delTime = Date.now() - archDepth;
    const safeLevel = Number(level);
    if (!Number.isFinite(safeLevel)) return;

    const sql = `DELETE FROM ${tableName} WHERE level = ${safeLevel} AND ts < ${delTime}`;

    try {
      const changes = await client.query(sql);
      logger.log(`${tableName}  Level=${safeLevel} Archday=${archDay}  Row(s) deleted ${changes}`, 1);
    } catch (err) {
      sendError('delete', err);
    }
  }

  async function deleteRecordsMax(tableName) {
    const archDepth = 1 * 86400000;
    const delTime = Date.now() - archDepth;
    const mes = 'Number of records exceeded ' + maxlogrecords + '!! All except the last day data was deleted!!';

    try {
      const changes = await client.query(`DELETE FROM ${tableName} WHERE ts < ${delTime}`);
      logger.log(`${tableName}  ${mes} Row(s) deleted ${changes}`, 1);
    } catch (err) {
      sendError('delete', err);
    }
  }

  function send(message) {
    if (channel.connected) channel.send(message);
  }

  function sendError(id, err) {
    logger.log(err);
    send({ id, error: utils.getShortErrStr(err) });
  }

  function processExit(code, err) {
    let msg = '';
    if (err) msg = 'ERROR: ' + utils.getShortErrStr(err) + ' ';

    if (client && client.pool) {
      client.pool.end();
      client.pool = null;
      msg += 'Close connection pool.';
    }

    logger.log(msg + ' Exit with code: ' + code);
    setTimeout(() => {
      channel.exit(code);
    }, 500);
  }

  async function sendDBSize() {
    if (!process.connected) return;

    try {
      const data = {};
      const sizeRows = await client.query(`
        SELECT used_blocks, block_size, wal_size 
        FROM pragma_database_size()
      `);

      let fileSizeMB = 0;
      if (sizeRows && sizeRows.length > 0) {
        const info = sizeRows[0];
        const usedBytes = Number(info.used_blocks || 0) * Number(info.block_size || 262144);
        const walBytes = parseDuckSizeToBytes(info.wal_size);
        fileSizeMB = (usedBytes + walBytes) / 1048576;
      }
      data.size = Math.round(fileSizeMB * 100) / 100;

      const needDelete = [];
      for (const name of tableNames) {
        const count = await getTableRecordsCount(name);
        data[name] = Number(count);
        if (maxlogrecords > 0 && count > maxlogrecords && name != 'mainlog') {
          needDelete.push(name);
        }
      }

      if (process.connected) process.send({ type: 'procinfo', data });

      if (!needDelete.length) return;

      for (const name of needDelete) {
        await deleteRecordsMax(name);
      }

      try {
        await client.run('CHECKPOINT;');
      } catch (_) {}
    } catch (e) {
      logger.log('sendDBSize ERROR: ' + util.inspect(e));
    }
  }

  async function getTableRecordsCount(name) {
    const result = await client.query(`SELECT Count(*) AS count FROM ${name}`);
    return result && result.length ? result[0].count : 0;
  }
};

function parseDuckSizeToBytes(sizeStr) {
  if (!sizeStr || typeof sizeStr !== 'string') return 0;
  const match = sizeStr.trim().match(/^([\d.]+)\s*(bytes|B|KiB|MiB|GiB|TiB|KB|MB|GB|TB)$/i);
  if (!match) return 0;
  const val = parseFloat(match[1]);
  const unit = match[2].toUpperCase();
  const multipliers = {
    BYTES: 1, B: 1,
    KIB: 1024, KB: 1000,
    MIB: 1024 ** 2, MB: 1000 ** 2,
    GIB: 1024 ** 3, GB: 1000 ** 3,
    TIB: 1024 ** 4, TB: 1000 ** 4,
  };
  return val * (multipliers[unit] || 1);
}

// Строка для создания таблиц в БД
function getCreateTableStr(tableName) {
  let result;
  switch (tableName) {
    case 'devicelog':
      result = 'did TEXT, prop TEXT, val TEXT, txt TEXT, ts bigint NOT NULL, tsid TEXT, cmd TEXT, sender TEXT';
      break;
    case 'pluginlog':
      result = 'unit TEXT, txt TEXT, level INTEGER, ts bigint NOT NULL, tsid TEXT, sender TEXT';
      break;
    case 'iseclog':
      result =
        'type TEXT, msg TEXT, subjid TEXT, subjname TEXT, result TEXT, changed TEXT, ip TEXT, class TEXT, app TEXT, version TEXT, objid TEXT, objname TEXT, level INTEGER, ts bigint NOT NULL, tsid TEXT, sender TEXT';
      break;
    default:
      result = 'tags TEXT, did TEXT, location TEXT, txt TEXT, level INTEGER, ts bigint NOT NULL, tsid TEXT, sender TEXT';
  }
  return 'CREATE TABLE IF NOT EXISTS ' + tableName + ' (' + result + ')';
}

function getColumns(tableName) {
  switch (tableName) {
    case 'devicelog':
      return ['did', 'prop', 'val', 'txt', 'ts', 'tsid', 'cmd', 'sender'];
    case 'pluginlog':
      return ['unit', 'txt', 'level', 'ts', 'tsid', 'sender'];
    case 'iseclog':
      return [
        'type',
        'msg',
        'subjid',
        'subjname',
        'objid',
        'objname',
        'result',
        'changed',
        'ip',
        'app',
        'class',
        'version',
        'level',
        'ts',
        'tsid',
        'sender',
      ];
    default:
      return ['tags', 'did', 'location', 'txt', 'level', 'ts', 'tsid', 'sender'];
  }
}
