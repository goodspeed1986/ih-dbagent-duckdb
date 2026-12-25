/**
 * dbagent main module
 */

const util = require('util');
const schedule = require('node-schedule');
const client = require('./client');
const utils = require('./utils');
const { promises: fs } = require('fs');

module.exports = async function (channel, opt, logger) {
  this.logger = logger;
  const options = getOptions(opt);
  let overflow = 0;
  let lastOverflow = 0;
  let maxTimeRead = 0;
  let maxTimeWrite = 0;

  const SEQ_TABLES = {
    timeline: 'timeline_id_seq',
    customtable: 'customtable_id_seq',
    formulas: 'formulas_id_seq',
    recids: 'recids_id_seq',
  };

  // Таблицы, для которых используем быстрый Appender-путь
  const FAST_INSERT_TABLES = {
    records: 'insertRecords',
    strrecords: 'insertStrRecords',
    staterecords: 'insertStateRecords',
  };

  const hoursRule = new schedule.RecurrenceRule();
  hoursRule.rule = '0 0 * * * *';

  schedule.scheduleJob(hoursRule, () => {
    send({ id: 'settings', type: 'settings' }); // Get settings for retention policy
  });

  options.dbPath = options.projectPath + '/db/histduck.db';
  logger.log('Options: ' + JSON.stringify(options), 2);

  setInterval(() => getDBSize(), 300000); // Get db size every 5 min

  try {
    await client.createPoolToDatabase(options, logger);
    if (!client.pool) throw { message: 'Client creation Failed!' };

    await createTable('records');
    await client.query(`CREATE SEQUENCE IF NOT EXISTS timeline_id_seq START 1;`);
    await createTable('timeline');

    await client.query(`CREATE SEQUENCE IF NOT EXISTS customtable_id_seq START 1;`);
    await createTable('customtable');

    await client.query(`CREATE SEQUENCE IF NOT EXISTS formulas_id_seq START 1;`);
    await createTable('formulas');

    await client.query(`CREATE SEQUENCE IF NOT EXISTS recids_id_seq START 1;`);
    await createTable('recids');

    await createTable('strrecords');
    await createTable('staterecords');

    await getDBSize();

    channel.on('message', ({ id, type, query, payload, table }) => {
      if (type == 'write' && table == 'customtable') return writeCustom(id, payload, table);
      if (type == 'update') {
        return table == 'customtable' ? updateCustom(query, payload, table) : update(query, payload, table);
      }
      if (type == 'remove') return removeCustom(id, payload, table);
      if (type == 'removeall') return removeAll(id, table);

      if (type == 'write') {
        if (overflow == 0) return write(id, payload, table);
        if (overflow == 1 && lastOverflow == 0) {
          lastOverflow = overflow;
          return sendError(id, 'The allocated space for the database has run out, increase the limit');
        }
      }
      if (type == 'read') return read(id, query);
      if (type == 'settings') return del(payload);
      if (type == 'run') return run(id, query);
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

  async function createTable(tableName) {
    return client.query(getCreateTableStr(tableName));
  }

  async function getDBSize() {
    try {
      const rows = await client.query(`
      SELECT 
        used_blocks, 
        total_blocks, 
        block_size, 
        wal_size 
      FROM pragma_database_size()
    `);

      let fileSizeMB = 0;
      if (rows && rows.length > 0) {
        const info = rows[0];
        // Реально занятый данными объём в байтах
        const usedBytes = Number(info.used_blocks || 0) * Number(info.block_size || 262144);
        // Парсим wal_size (приходит строкой вида '0 bytes', '12.5 MiB', '1.2 GiB')
        const walBytes = parseDuckSizeToBytes(info.wal_size);
        fileSizeMB = (usedBytes + walBytes) / 1048576;
      }

      const roundedSize = Math.round(fileSizeMB * 100) / 100;

      if (process.connected) {
        process.send({ type: 'procinfo', data: { size: roundedSize } });
      }

      overflow = roundedSize > options.dbLimit ? 1 : 0;
      if (!overflow) lastOverflow = 0;

      if (process.connected) {
        process.send({ type: 'procinfo', data: { overflow } });
      }
    } catch (e) {
      logger.log('getDBSize ERROR: ' + util.inspect(e), 1);
    } finally {
      maxTimeRead = 0;
      maxTimeWrite = 0;
    }
  }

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


  /**
   * @param {String} id - request uuid
   * @param {Array of Objects} payload - [{ dn, prop, ts, val, id, q }]
   */
  async function write(id, payload, table) {
    const beginTime = Date.now();
    const tableName = table || 'records';

    if (!payload || !payload.length) return;

    // ──────── Быстрый путь для records / strrecords / staterecords ────────
    const fastMethod = FAST_INSERT_TABLES[tableName];
    if (fastMethod) {
      const rows = payload.map(r => ({
        ts: r.ts,
        id: r.id,
        val: r.val, // null сохраняется как SQL NULL
        q: r.q ?? 0,
      }));

      try {
        await client[fastMethod](rows);
        const endTime = Date.now();
        if (maxTimeWrite < endTime - beginTime) {
          maxTimeWrite = endTime - beginTime;
          if (process.connected) {
            process.send({
              type: 'procinfo',
              data: { lastMaxTimeWrite: maxTimeWrite, lastMaxCountWrite: payload.length },
            });
          }
        }
      } catch (err) {
        sendError(id, err);
      }
      return;
    }

    // ──────── Стандартный SQL-путь для остальных таблиц ────────
    let columns = getColumns(tableName);
    const seqName = SEQ_TABLES[tableName];

    let allColumns;
    let values;

    if (seqName) {
      const dataColumns = columns.filter(c => c !== 'id');
      allColumns = ['id', ...dataColumns];

      values = utils.formValues(payload, dataColumns);
      if (!values || !values.length) return;

      const values1 = values.map(i => `(nextval('${seqName}'), ${i})`).join(', ');
      const sql = `INSERT INTO ${tableName} (${allColumns.join(', ')}) VALUES ${values1}`;
      logger.log('Sql ' + sql, 1);

      try {
        await client.query(sql);
        const endTime = Date.now();
        if (maxTimeWrite < endTime - beginTime) {
          maxTimeWrite = endTime - beginTime;
          if (process.connected) {
            process.send({
              type: 'procinfo',
              data: { lastMaxTimeWrite: maxTimeWrite, lastMaxCountWrite: payload.length },
            });
          }
        }
        logger.log('Write query id=' + id + util.inspect(payload), 2);
      } catch (err) {
        sendError(id, err);
      }
      return;
    }

    columns = getColumns(tableName);
    values = utils.formValues(payload, columns);
    if (!values || !values.length) return;

    const query = 'INSERT INTO ' + tableName + ' (' + columns.join(',') + ') VALUES ';
    const values1 = values.map(i => `(${i})`).join(', ');
    const sql = query + ' ' + values1;
    logger.log('Sql ' + sql, 1);

    try {
      await client.query(sql);
      const endTime = Date.now();
      if (maxTimeWrite < endTime - beginTime) {
        maxTimeWrite = endTime - beginTime;
        if (process.connected) {
          process.send({
            type: 'procinfo',
            data: { lastMaxTimeWrite: maxTimeWrite, lastMaxCountWrite: payload.length },
          });
        }
      }
      logger.log('Write query id=' + id + util.inspect(payload), 2);
    } catch (err) {
      sendError(id, err);
    }
  }

  async function writeCustom(id, payload, table) {
    logger.log('writeCustom' + util.inspect(payload), 1);
    const columns = getColumns(table);
    const query = 'INSERT INTO ' + table + ' (' + columns.join(',') + ') VALUES ';
    const values = payload
      .map(i => {
        const safeName = String(i.name ?? '').replace(/'/g, "''");
        const safePayload = (typeof i.payload === 'string' ? i.payload : JSON.stringify(i.payload ?? {})).replace(
          /'/g,
          "''"
        );
        return `(nextval('customtable_id_seq'), '${safeName}', ${Number(i.ts)}, '${safePayload}'::JSON)`;
      })
      .join(', ');
    const sql = query + ' ' + values;
    logger.log('SQL ' + sql, 1);
    try {
      await client.run(sql);
    } catch (err) {
      sendError(id, err);
    }
  }

  async function updateCustom(query, payload, table) {
    logger.log('updateCustom ' + util.inspect(payload), 1);
    if (query.sql) {
      try {
        await client.run(query.sql);
      } catch (err) {
        sendError('update', err);
      }
      return;
    }

    for (let j = 0; j < payload.length; j++) {
      const patch = payload[j].$set;
      const patchJson = JSON.stringify(patch).replace(/'/g, "''");

      const sql = `UPDATE ${table} 
                   SET payload = json_merge_patch(payload, '${patchJson}'::JSON)
                   WHERE ID = ${payload[j].id}`;

      logger.log('updateCustom ' + sql, 1);
      try {
        await client.run(sql);
      } catch (err) {
        sendError('update', err);
      }
    }
  }

  async function update(query, payload, table) {
    logger.log('update ' + util.inspect(payload), 1);

    if (query.sql) {
      try {
        await client.run(query.sql);
      } catch (err) {
        sendError('update', err);
      }
      return;
    }

    for (let j = 0; j < payload.length; j++) {
      const setObj = payload[j].$set || {};
      const fieldsArr = Object.keys(setObj);
      if (!fieldsArr.length) continue;

      const setParts = [];
      const indexedFields = {};

      for (const field of fieldsArr) {
        const fieldVal = setObj[field];

        if (fieldVal !== null && typeof fieldVal === 'object' && !Array.isArray(fieldVal)) {
          const keys = Object.keys(fieldVal);
          const hasIndexed = keys.some(k => k.indexOf('[') > 0);

          if (hasIndexed) {
            indexedFields[field] = fieldVal;
          } else {
            const patchJson = JSON.stringify(fieldVal).replace(/'/g, "''");
            setParts.push(`${field} = json_merge_patch(${field}, '${patchJson}'::JSON)`);
          }
        } else {
          setParts.push(getFieldSet(field, fieldVal));
        }
      }

      for (const [column, updates] of Object.entries(indexedFields)) {
        const current = await fetchJsonColumn(table, payload[j].id, column);
        applyIndexedUpdates(current, updates, column);
        const newJson = JSON.stringify(current).replace(/'/g, "''");
        setParts.push(`${column} = '${newJson}'::JSON`);
      }

      if (!setParts.length) continue;

      const sql = `UPDATE ${table} SET ${setParts.join(', ')} WHERE ID = ${payload[j].id}`;
      try {
        await client.run(sql);
      } catch (err) {
        sendError('update', err);
      }
    }
  }

  function getFieldSet(field, val) {
    if (val === null || val === undefined) return `${field} = NULL`;
    if (typeof val === 'number' || typeof val === 'boolean') return `${field} = ${val}`;
    if (typeof val === 'string') return `${field} = '${val.replace(/'/g, "''")}'`;
    const json = JSON.stringify(val).replace(/'/g, "''");
    return `${field} = '${json}'::JSON`;
  }

  async function fetchJsonColumn(table, id, column) {
    const res = await client.run(`SELECT ${column} AS v FROM ${table} WHERE ID = ${id}`);
    let row;
    if (res && typeof res.getRowObjects === 'function') {
      row = res.getRowObjects()[0];
    } else if (Array.isArray(res)) {
      row = res[0];
    } else if (res && res.rows) {
      row = res.rows[0];
    }

    let raw = row ? (row.v !== undefined ? row.v : row[column]) : null;
    if (raw == null) return {};
    if (typeof raw === 'string') {
      try {
        return JSON.parse(raw);
      } catch {
        return {};
      }
    }
    return raw;
  }

  function applyIndexedUpdates(obj, updates, column) {
    for (const [key, val] of Object.entries(updates)) {
      const m = key.match(/^(.+)\[(\d+)\]$/);
      if (!m) {
        obj[key] = val;
        continue;
      }
      const [, prop, idxStr] = m;
      const idx = Number(idxStr);
      if (!Array.isArray(obj[prop])) obj[prop] = [];
      obj[prop][idx] = column === 'jrows' ? Number(val) : val;
    }
  }

  async function removeCustom(id, payload, table) {
    logger.log('removeCustom' + util.inspect(payload), 1);
    const values = payload.map(i => Number(i.id)).filter(Number.isFinite).join(', ');
    if (!values) return;
    const sql = `DELETE FROM ${table} WHERE id IN (${values})`;
    try {
      const changes = await client.query(sql);
      send({ id, payload: changes });
      logger.log(`Row(s) removed ${changes}`, 2);
    } catch (err) {
      sendError(id || 'remove', err);
    }
  }

  async function removeAll(id, table) {
    logger.log('removeall' + table, 1);
    const sql = `DELETE FROM ${table}`;
    try {
      const changes = await client.query(sql);
      logger.log(`All rows removed ${changes}`, 1);
      send({ id, payload: changes });
    } catch (err) {
      sendError(id || 'removeall', err);
    }
  }

  async function del(payload) {
    if (!payload) return;
    const { rp, rpstr } = payload;
    await delPointsForTable(rp, 'records');
    await delPointsForTable(rpstr, 'strrecords');

    // Возвращаем освобождённые блоки в пул свободных страниц
    try {
      await client.run('CHECKPOINT;');
    } catch (err) {
      logger.log('CHECKPOINT after del warning: ' + util.inspect(err), 1);
    }
  }

  async function delPointsForTable(arr, tableName) {
    if (!arr || !arr.length) return;

    const archDays = [1, 7, 15, 30, 90, 180, 360, 366, 500, 732, 1098];
    for (const archDay of archDays) {
      const arrDnProp = arr.filter(object => object.days == archDay);
      await deletePoints(tableName, archDay, arrDnProp);
    }
  }

  async function deletePoints(tableName, archDay, arrId) {
    if (!archDay || archDay <= 0) archDay = 1;
    if (!arrId.length) return;

    const archDepth = archDay * 86400000;
    const delTime = Date.now() - archDepth;

    const ids = arrId.map(i => Number(i.id)).filter(Number.isFinite);
    if (!ids.length) return;

    const idsJson = JSON.stringify(ids);

    try {
      const sql = `DELETE FROM ${tableName} WHERE ts < ${delTime} AND id IN (SELECT unnest('${idsJson}'::BIGINT[]))`;
      logger.log('deletePoints SQL: ' + sql, 1);

      const changes = await client.query(sql);
      logger.log(`Row(s) deleted ${changes}`, 1);
    } catch (err) {
      sendError('delete', err);
    }
  }

  async function read(id, queryObj) {
    const beginTime = Date.now();
    let idarr;
    let dnarr;
    try {
      logger.log('queryObj: ' + util.inspect(queryObj), 2);
      let queryStr;
      if (queryObj.sql) {
        queryStr = queryObj.sql;
      } else {
        if (!queryObj.dn_prop) throw { message: 'Expected dn_prop in query ' };
        if (queryObj.table == 'timeline') {
          dnarr = queryObj.dn_prop.split(',');
          queryStr = utils.getQueryStrDn(queryObj, dnarr);
        } else {
          idarr = queryObj.ids.split(',');
          queryStr = utils.getQueryStrId(queryObj, idarr);
        }
      }
      logger.log('SQL: ' + queryStr, 2);

      const result = await client.query(utils.normalizeSql(queryStr));
      const endTime = Date.now();
      if (maxTimeRead < endTime - beginTime) {
        maxTimeRead = endTime - beginTime;
        if (process.connected) {
          process.send({ type: 'procinfo', data: { lastMaxTimeRead: maxTimeRead, lastMaxCountRead: result.length } });
        }
      }
      logger.log('Get result ' + id, 2);
      let payload = [];
      if (queryObj.sql || queryObj.table == 'timeline') {
        payload = result;
        payload.forEach(obj => {
          obj.ts = Number(obj.ts);
        });
      } else {
        payload = queryObj.target == 'trend' ? formForTrend(result) : utils.recordsFor(result, queryObj, logger);
      }

      logger.log('payload ' + util.inspect(payload), 2);
      send({ id, query: queryObj, payload });
    } catch (err) {
      sendError(id, err);
    }

    function formForTrend(res) {
      return idarr.length == 1 ? res.map(item => [Number(item.ts), item.val]) : utils.recordsForTrend(res, idarr);
    }
  }

  async function run(id, queryObj) {
    try {
      if (!queryObj.sql) throw { message: 'Expect sql clause!' };
      const sql = queryObj.sql;
      logger.log('run:' + util.inspect(sql), 1);
      const payload = await client.run(sql);
      send({ id, payload });
    } catch (err) {
      sendError(id, err);
    }
  }

  function send(message) {
    if (channel.connected) channel.send(message);
  }

  function sendError(id, err) {
    logger.log(err);
    send({ id, error: utils.getShortErrStr(err) });
  }

  function getOptions(argOpt) {
    return Object.assign({}, argOpt);
  }

  function processExit(code, err) {
    let msg = '';
    if (err) msg = 'ERROR: ' + utils.getShortErrStr(err) + ' ';

    if (client && client.pool) {
      client.pool.end();
      msg += 'Close connection pool.';
    }

    logger.log(msg + ' Exit with code: ' + code);
    setTimeout(() => {
      channel.exit(code);
    }, 500);
  }
};

// Частные функции
function getCreateTableStr(tableName) {
  let result;
  switch (tableName) {
    case 'timeline':
      result = `id INTEGER PRIMARY KEY,
        dn text NOT NULL, 
        prop text,
        start bigint NOT NULL,
        "end" bigint NOT NULL,
        state text`;
      break;
    case 'customtable':
      result = `id INTEGER PRIMARY KEY, 
        name text NOT NULL, 
        ts bigint NOT NULL, 
        payload json`;
      break;
    case 'formulas':
      result = `id INTEGER PRIMARY KEY,
        rid text NOT NULL,
        title text NOT NULL,
        description text,
        comments text,
        active integer,
        ts bigint,
        jhead json,
        jrows json`;
      break;

    case 'recids':
      result = `id INTEGER PRIMARY KEY, 
        did text NOT NULL, 
        dn text NOT NULL, 
        prop text NOT NULL`;
      break;

    case 'strrecords':
      result = 'ts bigint NOT NULL, id integer, val text, q integer';
      break;

    case 'staterecords':
      result = 'ts bigint NOT NULL, id integer, val integer, q integer';
      break;

    case 'records':
      result = 'ts bigint NOT NULL, id integer, val real, q integer';
      break;

    default:
      result = 'ts bigint NOT NULL, id integer, val real, q integer';
  }
  return 'CREATE TABLE IF NOT EXISTS ' + tableName + ' (' + result + ')';
}

function getColumns(tableName) {
  switch (tableName) {
    case 'timeline':
      return ['id', 'dn', 'prop', 'start', '"end"', 'state'];
    case 'customtable':
      return ['id', 'name', 'ts', 'payload'];
    case 'formulas':
      return ['id', 'rid', 'title', 'active', 'ts', 'description', 'comments', 'jhead', 'jrows'];

    case 'recids':
      return ['id', 'did', 'dn', 'prop'];

    default:
      return ['ts', 'id', 'val', 'q'];
  }
}
