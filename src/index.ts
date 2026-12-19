import 'reflect-metadata';
import {
  type DynamicModule,
  type FactoryProvider,
  Inject,
  Module,
  type ModuleMetadata,
  type OnApplicationShutdown,
} from '@nestjs/common';
import {
  BigInt as SqlBigInt,
  Bit,
  ConnectionPool,
  DateTime2,
  Int,
  NVarChar,
  Table as SqlTable,
  type config,
  type IBulkResult,
  type ISqlType,
} from 'mssql';

const TABLE_METADATA = Symbol('nestjs-mssql-orm:table');
const COLUMNS_METADATA = Symbol('nestjs-mssql-orm:columns');
const MSSQL_MODULE_OPTIONS = Symbol('nestjs-mssql-orm:options');

/** Injection token of the connection pool opened by `MssqlModule.forRootAsync()`. */
export const MSSQL_CONNECTION = Symbol('nestjs-mssql-orm:connection');

/** A type from the `mssql` package: `NVarChar(MAX)`, `Decimal(10, 2)`, `Int`… */
export type ColumnType = ISqlType | (() => ISqlType);

export interface TableOptions {
  /** Table name, `schema.table` or `database.schema.table`. Default: the class name in lower case. */
  name?: string;
}

export interface ColumnOptions {
  /** Column name. Default: the property name in lower case. */
  name?: string;
  /** SQL type. Default: inferred from the TypeScript type of the property. */
  type?: ColumnType;
}

interface TablePath {
  database?: string;
  schema?: string;
  name: string;
}

interface ColumnDefinition {
  property: string;
  name: string;
  type: ColumnType;
}

const MAX_IDENTIFIER_LENGTH = 128;
const CONTROL_CHARACTERS = /[\u0000-\u001f\u007f]/;

function assertIdentifier(value: unknown, what: string): string {
  if (
    typeof value !== 'string' ||
    value.length === 0 ||
    value.length > MAX_IDENTIFIER_LENGTH ||
    CONTROL_CHARACTERS.test(value)
  ) {
    throw new TypeError(
      `Invalid ${what} '${String(value)}': expected 1 to ${MAX_IDENTIFIER_LENGTH} characters, without control characters`,
    );
  }
  return value;
}

/** `[name]`, with any `]` doubled, as SQL Server reads a quoted identifier. */
function quoteIdentifier(name: string): string {
  return `[${name.replace(/]/g, ']]')}]`;
}

/** `[db].[schema].[table]`; `[db]..[table]` keeps the default schema of that database. */
function quotePath({ database, schema, name }: TablePath): string {
  const parts = database
    ? [database, schema, name]
    : schema
      ? [schema, name]
      : [name];
  return parts.map((part) => (part ? quoteIdentifier(part) : '')).join('.');
}

function parseTablePath(name: string): TablePath {
  let parsed: SqlTable;
  try {
    parsed = new SqlTable(assertIdentifier(name, 'table name'));
  } catch (error) {
    throw new TypeError(
      `Invalid table name '${name}': ${(error as Error).message}`,
    );
  }

  const path: TablePath = { name: assertIdentifier(parsed.name, 'table name') };
  if (parsed.schema) {
    path.schema = assertIdentifier(parsed.schema, 'schema name');
  }
  if (parsed.database) {
    path.database = assertIdentifier(parsed.database, 'database name');
  }

  if (path.name.startsWith('#')) {
    // A temporary table lives on one connection, and each request may get another one from the pool
    throw new TypeError(
      `Invalid table name '${name}': temporary tables are not supported`,
    );
  }
  return path;
}

/**
 * The SQL type of a property, from its `design:type` metadata.
 * A union such as `string | null` is emitted as `Object` and has no inferred type.
 */
function inferSqlType(designType: unknown): ColumnType | undefined {
  switch (designType) {
    case Number:
      return Int();
    case String:
      return NVarChar(128);
    case Boolean:
      return Bit();
    case BigInt:
      return SqlBigInt();
    case Date:
      return DateTime2();
    default:
      return undefined;
  }
}

function getColumns(target: object): ColumnDefinition[] {
  return Reflect.getMetadata(COLUMNS_METADATA, target) ?? [];
}

export function Table(options: TableOptions = {}): ClassDecorator {
  return (target) => {
    Reflect.defineMetadata(
      TABLE_METADATA,
      parseTablePath(options.name ?? target.name.toLowerCase()),
      target,
    );
  };
}

export function Column(options: ColumnOptions = {}): PropertyDecorator {
  return (target, propertyKey) => {
    const owner = target.constructor;
    const where = `${owner.name}.${String(propertyKey)}`;

    if (typeof propertyKey !== 'string') {
      throw new TypeError(
        `@Column() on ${where}: a column must be a string property`,
      );
    }

    const name = assertIdentifier(
      options.name ?? propertyKey.toLowerCase(),
      `column name of ${where}`,
    );
    if (name.includes(']')) {
      // mssql writes the column name between brackets without escaping it in `create table`
      throw new TypeError(
        `Invalid column name '${name}' of ${where}: ']' is not supported`,
      );
    }

    const designType: unknown = Reflect.getMetadata(
      'design:type',
      target,
      propertyKey,
    );
    const type = options.type ?? inferSqlType(designType);
    if (!type) {
      const found =
        typeof designType === 'function'
          ? designType.name
          : 'no type metadata (is emitDecoratorMetadata on?)';
      throw new TypeError(
        `@Column() cannot infer the SQL type of ${where} from ${found}: pass one, e.g. @Column({ type: NVarChar(MAX) })`,
      );
    }

    // A copy, so that a subclass never adds its columns to its parent class
    Reflect.defineMetadata(
      COLUMNS_METADATA,
      [...getColumns(owner), { property: propertyKey, name, type }],
      owner,
    );
  };
}

/** What `insert()` returns: nothing is sent to SQL Server before `exec()`. */
export interface MssqlResult<R> {
  exec(): Promise<R>;
}

export interface MssqlTableRef {
  /** `DROP TABLE IF EXISTS` on this table. */
  drop(): Promise<void>;
}

export interface MssqlTable<T = unknown> {
  readonly table: MssqlTableRef;
  /**
   * The same table in another database of the same server, through the same connection pool.
   * Returns a new object: the table it is called on keeps its database.
   */
  withDatabase(name: string): MssqlTable<T>;
  /** Bulk insert the rows, creating the table first if it does not exist. */
  insert(rows: T | T[]): MssqlResult<IBulkResult>;
}

class MssqlTableImpl<T> implements MssqlTable<T> {
  public constructor(
    private readonly path: TablePath,
    private readonly columns: readonly ColumnDefinition[],
    private readonly pool?: ConnectionPool,
  ) {}

  public connect(pool: ConnectionPool): MssqlTableImpl<T> {
    return new MssqlTableImpl<T>(this.path, this.columns, pool);
  }

  public get table(): MssqlTableRef {
    return { drop: () => this.drop() };
  }

  public withDatabase(name: string): MssqlTable<T> {
    const path = {
      ...this.path,
      database: assertIdentifier(name, 'database name'),
    };
    return new MssqlTableImpl<T>(path, this.columns, this.pool);
  }

  public insert(rows: T | T[]): MssqlResult<IBulkResult> {
    const list = rows == null ? [] : Array.isArray(rows) ? rows : [rows];
    if (!list.length || !this.columns.length) {
      // Nothing to send: SQL Server is not called, so the table is not created either
      return { exec: async () => ({ rowsAffected: 0 }) };
    }

    // A new mssql Table for each call: rows are never shared between inserts
    const table = new SqlTable();
    table.name = this.path.name;
    table.schema = this.path.schema;
    table.database = this.path.database;
    table.path = quotePath(this.path);
    table.create = true;

    for (const column of this.columns) {
      // mssql sets the name on the type object it gets, so it gets its own copy
      const type =
        typeof column.type === 'function' ? column.type() : { ...column.type };
      table.columns.add(column.name, type, { nullable: true });
    }

    for (const row of list) {
      const record = row as Record<string, unknown>;
      // The values are checked by mssql, which takes more than it declares (a bigint, for example)
      const values = this.columns.map((column) => record[column.property]);
      table.rows.add(...(values as Parameters<SqlTable['rows']['add']>));
    }

    return { exec: async () => this.getPool().request().bulk(table) };
  }

  private async drop(): Promise<void> {
    await this.getPool()
      .request()
      .query(`DROP TABLE IF EXISTS ${quotePath(this.path)}`);
  }

  private getPool(): ConnectionPool {
    if (!this.pool) {
      throw new Error(
        `Table ${quotePath(this.path)} has no connection: inject it with @InjectTable() after MssqlModule.forFeature()`,
      );
    }
    return this.pool;
  }
}

export class TableFactory {
  /** A table without a connection: register it with `MssqlModule.forFeature()`, then inject it. */
  public static createForClass<T>(target: new () => T): MssqlTable<T> {
    const path: TablePath =
      Reflect.getOwnMetadata(TABLE_METADATA, target) ??
      parseTablePath(target.name.toLowerCase());

    return new MssqlTableImpl<T>(path, getColumns(target));
  }
}

/** Injection token of a table registered with `MssqlModule.forFeature({ name })`. */
export function getMssqlTable(tableName: string): string {
  return `MSSQL_ORM_TABLE_${tableName.toUpperCase()}`;
}

export function InjectTable(
  tableName: string,
): PropertyDecorator & ParameterDecorator {
  return Inject(getMssqlTable(tableName));
}

export interface TableDefinition {
  name: string;
  table: MssqlTable;
}

export interface MssqlModuleFactoryOptions {
  config: config;
}

export interface MssqlModuleAsyncOptions extends Pick<
  ModuleMetadata,
  'imports'
> {
  useFactory: (
    ...args: any[]
  ) => Promise<MssqlModuleFactoryOptions> | MssqlModuleFactoryOptions;
  inject?: FactoryProvider['inject'];
}

async function openPool(
  options: MssqlModuleFactoryOptions,
): Promise<ConnectionPool> {
  if (!options?.config) {
    throw new Error(
      'MssqlModule.forRootAsync(): useFactory must return { config }',
    );
  }
  // Awaited here, so the application does not start when SQL Server cannot be reached
  return new ConnectionPool(options.config).connect();
}

@Module({})
class MssqlCoreModule implements OnApplicationShutdown {
  public constructor(
    @Inject(MSSQL_CONNECTION) private readonly pool: ConnectionPool,
  ) {}

  public async onApplicationShutdown(): Promise<void> {
    await this.pool.close();
  }
}

@Module({})
export class MssqlModule {
  /** Opens one connection pool for the whole application. */
  public static forRootAsync(options: MssqlModuleAsyncOptions): DynamicModule {
    return {
      module: MssqlCoreModule,
      global: true,
      imports: options.imports ?? [],
      providers: [
        {
          provide: MSSQL_MODULE_OPTIONS,
          useFactory: options.useFactory,
          inject: options.inject ?? [],
        },
        {
          provide: MSSQL_CONNECTION,
          useFactory: openPool,
          inject: [MSSQL_MODULE_OPTIONS],
        },
      ],
      exports: [MSSQL_CONNECTION],
    };
  }

  /** Makes a table injectable with `@InjectTable(name)`, connected to the pool of `forRootAsync()`. */
  public static forFeature(definition: TableDefinition): DynamicModule {
    const token = getMssqlTable(definition.name);
    const { table } = definition;
    if (!(table instanceof MssqlTableImpl)) {
      throw new TypeError(
        `MssqlModule.forFeature(): '${definition.name}' must come from TableFactory.createForClass()`,
      );
    }

    return {
      module: MssqlModule,
      providers: [
        {
          provide: token,
          useFactory: (pool: ConnectionPool) => table.connect(pool),
          inject: [MSSQL_CONNECTION],
        },
      ],
      exports: [token],
    };
  }
}
