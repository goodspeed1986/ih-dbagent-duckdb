/**
 * DuckDB клиент на базе @duckdb/node-api
 * + pg-style совместимость
 * + раздельные соединения (query / appender / quack)
 * + ускоренные вставки в records / strrecords / staterecords
 * + защита от раздувания памяти при больших выборках
 */

const { DuckDBInstance } = require('@duckdb/node-api');
const utils = require('./utils');
const path = require('path');
const fs = require('fs');

module.exports = {
    instance: null,
    conn: null,
    appenderConn: null,
    quackConn: null,
    pool: null,
    logger: console,
    _appenderQueue: Promise.resolve(),

    async createPoolToDatabase(dbopt = {}, logger = console) {
        this.logger = logger;
        const folder = path.dirname(dbopt.dbPath);
        if (!fs.existsSync(folder)) {
            fs.mkdirSync(folder, { recursive: true });
        }

        const extPath = path.join(__dirname, '..', 'node_modules/@duckdb/extensions');

        this.instance = await DuckDBInstance.create(dbopt.dbPath, {
            threads: dbopt.threads || 8,
            access_mode: 'READ_WRITE',
            extension_directory: extPath,
            memory_limit: dbopt.memLimit ? dbopt.memLimit + 'GB' : '4GB',
            preserve_insertion_order: dbopt.preserve,
        });

        // 1. Основное соединение для SQL-запросов (SELECT / UPDATE / DELETE / обычные INSERT)
        this.conn = await this.instance.connect();

        // 2. Выделенное соединение для потоковых вставок через Appender
        this.appenderConn = await this.instance.connect();

        await this.conn.run(`SET allocator_background_threads = true;`);
        logger.log('✅ SET allocator_background_threads');

        // 3. Отдельное соединение для Quack Server (если не отключен в опциях)
        if (dbopt.quack !== false) {
            this.quackConn = await this.instance.connect();
            await this.quackConn.run(`LOAD quack;`);
            logger.log('✅ Quack extension загружен');

            const quackUri = dbopt.quackUri || 'quack:localhost:9495';
            const quackToken = (dbopt.quackToken || 'Intra_secret').replace(/'/g, "''");

            await this.quackConn.runAndReadAll(`
                CALL quack_serve('${quackUri}', token = '${quackToken}');
            `);
            logger.log(`🚀 Quack Server запущен на ${quackUri}`);
        }

        // ──────── Фейковый pg-pool ────────
        this.pool = {
            query: async (sqlOrConfig, values, callback) => {
                const text = typeof sqlOrConfig === 'string' ? sqlOrConfig : sqlOrConfig.text;
                let params = values || (sqlOrConfig?.values ?? []);
                if (!Array.isArray(params)) params = [];

                try {
                    let rows;
                    if (params.length > 0) {
                        const prepared = await this.conn.prepare(text);
                        for (let i = 0; i < params.length; i++) {
                            await prepared.bind(i + 1, params[i]);
                        }
                        const result = await prepared.run();
                        rows = await result.getRowObjects();
                    } else {
                        const reader = await this.conn.runAndReadAll(text);
                        rows = reader.getRowObjects();
                    }

                    utils.convertBigint(rows);

                    const res = {
                        rows,
                        rowCount: rows.length,
                        command: text.trim().split(/\s+/)[0].toUpperCase(),
                    };

                    if (callback) callback(null, res);
                    return res;
                } catch (err) {
                    if (callback) callback(err);
                    throw err;
                }
            },

            end: () => {
                for (const key of ['appenderConn', 'quackConn', 'conn']) {
                    if (this[key]) {
                        try {
                            this[key].closeSync();
                        } catch (_) {
                            // Игнорируем ошибки при завершении процесса
                        }
                        this[key] = null;
                    }
                }
            },
            close: async () => this.pool.end(),
        };

        this.run = async (sql, values = []) => this.pool.query(sql, values);
        this.query = async (sql, values = []) => (await this.pool.query(sql, values)).rows;

        this.logger.log(`DuckDB подключение создано`);
        return this.pool;
    },

    /**
     * Последовательная очередь для Appender, чтобы параллельные записи
     * в records / strrecords / staterecords не конфликтовали на одном appenderConn.
     */
    _withAppenderLock(fn) {
        const next = this._appenderQueue.then(fn, fn);
        this._appenderQueue = next.catch(() => { });
        return next;
    },

    // ==================== УСКОРЕННЫЕ ВСТАВКИ ====================

    async insertMany(tableName, rows) {
        if (!rows?.length) return { rowCount: 0 };
        const sql = `INSERT INTO ${tableName} SELECT * FROM unnest($1)`;
        return this.run(sql, [rows]);
    },

    /**
     * records: ts BIGINT, id INTEGER, val REAL, q INTEGER
     */
    async insertRecords(records) {
        if (!records?.length) return { rowCount: 0 };

        return this._withAppenderLock(async () => {
            const appender = await this.appenderConn.createAppender('records');
            try {
                for (const r of records) {
                    appender.appendBigInt(r.ts != null ? BigInt(r.ts) : null);
                    appender.appendInteger(r.id != null ? Number(r.id) : null);
                    appender.appendFloat(r.val != null ? Number(r.val) : null);
                    appender.appendInteger(r.q != null ? Number(r.q) : null);
                    appender.endRow();
                }
                appender.flushSync();
                return { rowCount: records.length };
            } finally {
                appender.closeSync();
            }
        });
    },

    async insertStrRecords(strs) {
        if (!strs?.length) return { rowCount: 0 };

        return this._withAppenderLock(async () => {
            const isPlainStrings = typeof strs[0] === 'string';
            const appender = await this.appenderConn.createAppender('strrecords');
            try {
                if (isPlainStrings) {
                    for (const s of strs) {
                        appender.appendNull(); // ts
                        appender.appendNull(); // id
                        appender.appendVarchar(s != null ? String(s) : null); // val
                        appender.appendNull(); // q
                        appender.endRow();
                    }
                } else {
                    for (const r of strs) {
                        appender.appendBigInt(r.ts != null ? BigInt(r.ts) : null);
                        appender.appendInteger(r.id != null ? Number(r.id) : null);
                        appender.appendVarchar(r.val != null ? String(r.val) : null);
                        appender.appendInteger(r.q != null ? Number(r.q) : null);
                        appender.endRow();
                    }
                }
                appender.flushSync();
                return { rowCount: strs.length };
            } finally {
                appender.closeSync();
            }
        });
    },

    async insertStateRecords(rows) {
        if (!rows?.length) return { rowCount: 0 };

        return this._withAppenderLock(async () => {
            const appender = await this.appenderConn.createAppender('staterecords');
            try {
                for (const r of rows) {
                    appender.appendBigInt(r.ts != null ? BigInt(r.ts) : null);
                    appender.appendInteger(r.id != null ? Number(r.id) : null);
                    appender.appendInteger(r.val != null ? Number(r.val) : null);
                    appender.appendInteger(r.q != null ? Number(r.q) : null);
                    appender.endRow();
                }
                appender.flushSync();
                return { rowCount: rows.length };
            } finally {
                appender.closeSync();
            }
        });
    },

    /**
     * Максимально быстрый вариант через Appender (для 500к+ строк).
     * rows = массив массивов в порядке колонок таблицы records.
     */
    async fastInsertAppender(tableName, rows) {
        if (!rows?.length) return;

        return this._withAppenderLock(async () => {
            const appender = await this.appenderConn.createAppender(tableName);
            try {
                for (const row of rows) {
                    appender.appendBigInt(row[0] != null ? BigInt(row[0]) : null);   // ts — BIGINT
                    appender.appendInteger(row[1] != null ? Number(row[1]) : null);  // id — INTEGER
                    appender.appendFloat(row[2] != null ? Number(row[2]) : null);    // val — REAL
                    appender.appendInteger(row[3] != null ? Number(row[3]) : null);  // q — INTEGER
                    appender.endRow();
                }
                appender.flushSync();
            } finally {
                appender.closeSync();
            }
        });
    },

    /**
     * Безопасный способ выполнить тяжёлую агрегацию и сразу записать результат в Parquet.
     * Не возвращает миллионы строк в Node.
     */
    async queryToParquet(sql, values = [], outputPath = null) {
        const rawPath = outputPath || `/tmp/duckdb_agg_${Date.now()}.parquet`;
        const safePath = rawPath.replace(/\\/g, '/').replace(/'/g, "''");

        const copySql = `
            COPY (
                ${sql}
            ) TO '${safePath}' (FORMAT PARQUET, COMPRESSION ZSTD);
        `;

        await this.run(copySql, values);
        return { filePath: rawPath, message: 'Результат записан в Parquet' };
    },

    async end() {
        if (this.pool) this.pool.end();
    },
};