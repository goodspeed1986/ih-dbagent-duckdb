const { DuckDBInstance } = require('@duckdb/node-api');
const utils = require('./utils');
const path = require('path');

class Sqlclient {
  constructor(opt = {}) {
    if (opt.bxpwd) {
      opt.password = utils.decryptBx(opt.bxpwd);
    }
    this.opt = opt;
    this.db = null;
    this.conn = null;
    this.quackUri = opt.quackUri || 'quack:localhost:9495';
    this.quackToken = opt.quackToken || 'Intra_secret';
    this.quackDisableSsl = opt.quackDisableSsl !== undefined ? Boolean(opt.quackDisableSsl) : true;
  }

  async connect() {
    try {
      const extPath = path.join(
        __dirname,
        '..',
        'node_modules/@duckdb/extensions'
      );
      this.db = await DuckDBInstance.create(':memory:', {
        extension_directory: extPath,
      });
      this.conn = await this.db.connect();
      await this.conn.run(`LOAD quack;`);
    } catch (err) {
      console.error('ERROR MY', err);
      throw new Error(`DuckDB connection failed: ${err.message}`);
    }
  }

  /**
   * Подготовка SQL-строки из queryObj.
   * Возвращает SQL-строку (без префикса remote_db. —
   * через quack_query префикс не нужен).
   */
  prepareQuery(queryObj) {
    let queryStr;
    if (typeof queryObj === 'string') {
      queryStr = queryObj;
    } else if (queryObj.sql) {
      queryStr = queryObj.sql;
    } else {
      if (!queryObj.ids) return '';
      const idarr = Array.isArray(queryObj.ids)
        ? queryObj.ids
        : queryObj.ids.split(',');
      queryStr = utils.getQueryStrId(queryObj, idarr);
    }
    return queryStr;
  }

  /**
   * Выполнение SQL через quack_query.
   * Используем runAndReadAll без создания лишнего PreparedStatement в C++ памяти.
   */
  async _quackQuery(sql) {
    if (!this.conn) {
      throw new Error('DuckDB connection is not initialized');
    }

    const escapedSql = sql.replace(/'/g, "''");
    const safeToken = String(this.quackToken).replace(/'/g, "''");
    const outerSql = `
      SELECT * FROM quack_query(
        '${this.quackUri}',
        '${escapedSql}',
        token := '${safeToken}'
      );
    `;

    const reader = await this.conn.runAndReadAll(outerSql);
    return reader.getRowObjects();
  }

  /**
   * Обычный query через quack_query.
   * Возвращает массив строк. BigInt конвертируется в Number.
   */
  async query(sql) {
    if (!sql || typeof sql !== 'string') {
      throw new Error('Expected query as SQL string!');
    }

    let rows;
    try {
      rows = await this._quackQuery(sql);
    } catch (err) {
      throw new Error(`Query failed: ${err.message}\nSQL: ${sql}`);
    }

    // Конвертация BigInt на месте
    if (rows.length > 0) {
      const bigintKeys = Object.keys(rows[0]).filter(
        (key) => typeof rows[0][key] === 'bigint'
      );
      if (bigintKeys.length > 0) {
        for (const item of rows) {
          for (const key of bigintKeys) {
            if (item[key] != null) {
              item[key] = Number(item[key]);
            }
          }
        }
      }
    }
    return rows;
  }

  /**
   * Пакетная вставка записей через quack_query (батчами по 500 строк).
   */
  async insertRecords(tableName, records) {
    if (!records || records.length === 0) return { rowCount: 0 };

    try {
      const columns = Object.keys(records[0]);
      const colsSql = columns.join(', ');
      const chunkSize = 500;
      let insertedCount = 0;

      for (let i = 0; i < records.length; i += chunkSize) {
        const chunk = records.slice(i, i + chunkSize);
        const valuesSql = chunk
          .map((record) => {
            const vals = columns
              .map((col) => this._toSqlLiteral(record[col]))
              .join(', ');
            return `(${vals})`;
          })
          .join(', ');

        const insertSql = `INSERT INTO ${tableName} (${colsSql}) VALUES ${valuesSql}`;
        await this._quackQuery(insertSql);
        insertedCount += chunk.length;
      }

      return { rowCount: insertedCount };
    } catch (err) {
      throw new Error(`Bulk insert failed: ${err.message}`);
    }
  }

  /**
   * Последовательное выполнение нескольких SQL.
   * ВНИМАНИЕ: quack_query stateless, атомарной транзакции нет.
   */
  async transaction(queries) {
    try {
      for (const queryItem of queries) {
        const queryStr =
          typeof queryItem === 'string' ? queryItem : queryItem.text;
        await this._quackQuery(queryStr);
      }
      return { success: true };
    } catch (err) {
      throw new Error(`Transaction failed: ${err.message}`);
    }
  }

  /**
   * Преобразование JS-значения в SQL-литерал.
   */
  _toSqlLiteral(v) {
    if (v === null || v === undefined) return 'NULL';
    if (typeof v === 'number') return Number.isFinite(v) ? String(v) : 'NULL';
    if (typeof v === 'boolean') return v ? 'TRUE' : 'FALSE';
    if (typeof v === 'bigint') return String(v);
    if (v instanceof Date) return `'${v.toISOString()}'`;
    if (typeof v === 'object') return `'${JSON.stringify(v).replace(/'/g, "''")}'`;
    return `'${String(v).replace(/'/g, "''")}'`;
  }

  close() {
    if (this.conn) {
      try {
        this.conn.closeSync();
      } catch (_) {
        /* ignore */
      }
      this.conn = null;
    }
    this.db = null;
  }
}

module.exports = Sqlclient;
