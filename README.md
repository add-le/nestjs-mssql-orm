# NestJS MSSQL ORM

[![GPLv3 License](https://img.shields.io/badge/License-GPL%20v3-yellow.svg)](https://opensource.org/licenses/)
[![Language TypeScript](https://img.shields.io/badge/Language-typescript-blue)](https://www.typescriptlang.org/)
[![Framework NestJS](https://img.shields.io/badge/Framework-nestjs-red)](https://nestjs.com/)

Mongoose-style tables for SQL Server in NestJS: describe a table with decorators, inject it into a service, insert rows in bulk.

It is used in production to export data to SQL Server. It covers bulk inserts and dropping a table, not queries: for those, inject the connection pool.

## Features

- `@Table()` and `@Column()` decorators on a plain class
- SQL types inferred from the TypeScript types, or set by hand
- `MssqlModule.forRootAsync()` opens one connection pool before the application starts, and closes it on shutdown
- `MssqlModule.forFeature()` and `@InjectTable()` inject a table where you need it, like `@InjectModel()` with Mongoose
- Bulk inserts that create the table if it does not exist yet
- `withDatabase()` to write the same table to another database, `table.drop()` to remove it
- One file, strict TypeScript, tested with NestJS 10, 11 and 12, mssql 11 and 12, and SQL Server 2022

## Installation

Install it from GitHub (npm builds it on install), with the `mssql` package and its types:

```bash
  npm install github:add-le/nestjs-mssql-orm mssql reflect-metadata
  npm install --save-dev @types/mssql
```

Or copy `src/index.ts` into your project (CommonJS projects only: in an ES module project, install the package).

Decorator metadata must be on in `tsconfig.json`:

```json
  "experimentalDecorators": true,
  "emitDecoratorMetadata": true
```

## Usage

Describe a table:

```ts
import { MAX, NVarChar } from 'mssql';
import { Column, Table, TableFactory } from 'nestjs-mssql-orm';

@Table({ name: 'shop.products' })
export class Product {
  @Column() id!: number;
  @Column() name!: string;
  @Column({ name: 'in_stock' }) inStock!: boolean;
  @Column({ name: 'added_at' }) addedAt!: Date;
  @Column({ type: NVarChar(MAX) }) description!: string | null;
}

export const ProductTable = TableFactory.createForClass(Product);
```

In an ES module project, the `mssql` package has no named exports: write `import sql from 'mssql'`, then `sql.NVarChar(sql.MAX)` and `sql.ConnectionPool`.

Register the connection and the table:

```ts
@Module({
  imports: [
    ConfigModule.forRoot(),
    MssqlModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        config: {
          server: config.getOrThrow('MSSQL_HOST'),
          user: config.getOrThrow('MSSQL_USER'),
          password: config.getOrThrow('MSSQL_PASSWORD'),
          database: config.getOrThrow('MSSQL_DATABASE'),
        },
      }),
    }),
    MssqlModule.forFeature({ name: 'products', table: ProductTable }),
  ],
  providers: [ProductService],
})
export class AppModule {}
```

Use it in a service:

```ts
@Injectable()
export class ProductService {
  constructor(
    @InjectTable('products') private readonly products: MssqlTable<Product>,
  ) {}

  async save(rows: Product[]): Promise<void> {
    await this.products.insert(rows).exec();
  }

  async archive(rows: Product[]): Promise<void> {
    const archive = this.products.withDatabase('archive');
    await archive.table.drop();
    await archive.insert(rows).exec();
  }
}
```

### Tables and columns

- `@Table({ name })` takes `table`, `schema.table` or `database.schema.table`. Without a name, the table is named after the class, in lower case.
- `@Column({ name, type })` names the column after the property, in lower case, unless `name` is set. Every column is created `NULL`.
- Without `type`, the SQL type comes from the TypeScript type:

| TypeScript    | SQL Server      |
| ------------- | --------------- |
| `number`      | `INT`           |
| `string`      | `NVARCHAR(128)` |
| `boolean`     | `BIT`           |
| `bigint`      | `BIGINT`        |
| `Date`        | `DATETIME2`     |
| anything else | set `type`      |

TypeScript emits a union such as `string | null` as `Object`, so it needs a `type` too (an optional `name?: string` does not).
A missing type fails when the class is loaded, with the class and the property in the message.

### Inserts

`insert(rows).exec()` bulk loads one row or an array of rows, and resolves with `{ rowsAffected }`.
It creates the table first if it does not exist. Each insert sends only its own rows.
With no rows, or a class without columns, it resolves with `{ rowsAffected: 0 }` without calling SQL Server.

### Connection

- `forRootAsync()` opens one connection pool and waits for it: if SQL Server cannot be reached, the application does not start.
- Every table registered with `forFeature()` uses that pool.
- The pool is closed when the application closes. To close it on `SIGTERM` too, call `app.enableShutdownHooks()`.
- For your own queries, inject the same pool:

```ts
@Injectable()
export class ReportService {
  constructor(
    @Inject(MSSQL_CONNECTION) private readonly pool: ConnectionPool,
  ) {}

  async countProducts(): Promise<number> {
    const result = await this.pool
      .request()
      .query<{ total: number }>('SELECT COUNT(*) AS total FROM shop.products');
    return result.recordset[0].total;
  }
}
```

### Another database, dropping a table

- `withDatabase(name)` returns the same table in another database of the server, on the same pool: `[archive].[shop].[products]` above.
  The injected table keeps its own database, so requests running at the same time do not mix databases.
  It replaces `db.useDb(name)`, which ran `USE` on one pooled connection: later requests could land in either database.
- `table.drop()` runs `DROP TABLE IF EXISTS` on the table, in its own schema (SQL Server 2016 or later).
- Names are written as bracket-quoted identifiers (`[name]`, with `]` doubled), never as raw SQL.

In unit tests of your services, provide a fake table under `getMssqlTable('products')`.

## Tests

```bash
  npm install
  npm test
```

`npm test` type-checks the code in strict mode, then runs the tests against a fake SQL Server.
To also run them against a real one, in Docker:

```bash
  docker run -d --platform linux/amd64 --name mssql-test -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD='<password>' -p 1433:1433 mcr.microsoft.com/mssql/server:2022-latest
  MSSQL_TEST_HOST=localhost MSSQL_TEST_PASSWORD='<password>' npm test
```

Use a strong password (8 characters or more, with upper case, lower case and digits), and wait until the server accepts connections (about a minute).
`MSSQL_TEST_PORT` and `MSSQL_TEST_USER` default to `1433` and `sa`. These tests create, then drop, the `orm_e2e_main` and `orm_e2e_archive` databases.

## Authors

- [@add-le](https://github.com/add-le)

## License

[GPL v3](https://github.com/add-le/nestjs-mssql-orm/blob/main/LICENSE)
