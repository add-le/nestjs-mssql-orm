import { Module, type ModuleMetadata } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { ConnectionPool, type Table } from 'mssql';
import { mock } from 'node:test';
import {
  MssqlModule,
  type MssqlModuleAsyncOptions,
  type TableDefinition,
} from '../src/index';

export interface Bulk {
  pool: ConnectionPool;
  path: string | undefined;
  create: boolean;
  declare: string;
  rows: unknown[][];
}

export interface FakeSqlServer {
  connects: number;
  closes: number;
  failConnect?: Error;
  bulks: Bulk[];
  queries: { pool: ConnectionPool; sql: string }[];
}

/**
 * Stands in for SQL Server: ConnectionPool connects without a network and records
 * what each request would send. Restore with mock.restoreAll().
 */
export function fakeSqlServer(): FakeSqlServer {
  const server: FakeSqlServer = {
    connects: 0,
    closes: 0,
    bulks: [],
    queries: [],
  };

  mock.method(ConnectionPool.prototype, 'connect', async function (
    this: ConnectionPool,
  ) {
    server.connects++;
    if (server.failConnect) throw server.failConnect;
    return this;
  } as never);

  mock.method(ConnectionPool.prototype, 'close', async function (
    this: ConnectionPool,
  ) {
    server.closes++;
  } as never);

  mock.method(ConnectionPool.prototype, 'request', function (
    this: ConnectionPool,
  ) {
    const pool = this;
    return {
      bulk: async (table: Table) => {
        server.bulks.push({
          pool,
          path: table.path,
          create: table.create,
          declare: (table as Table & { declare(): string }).declare(),
          rows: table.rows.map((row) => [...row]),
        });
        return { rowsAffected: table.rows.length };
      },
      query: async (sql: string) => {
        server.queries.push({ pool, sql });
        return { recordset: [], rowsAffected: [0] };
      },
    };
  } as never);

  return server;
}

/** A Nest application context with the module under test, as an application would build it. */
export async function bootstrap(
  tables: TableDefinition[],
  root: MssqlModuleAsyncOptions = {
    useFactory: () => ({ config: { server: 'localhost' } }),
  },
  imports: ModuleMetadata['imports'] = [],
) {
  @Module({
    imports: [
      ...imports,
      MssqlModule.forRootAsync(root),
      ...tables.map((table) => MssqlModule.forFeature(table)),
    ],
  })
  class AppModule {}

  return NestFactory.createApplicationContext(AppModule, {
    logger: false,
    abortOnError: false,
  });
}
