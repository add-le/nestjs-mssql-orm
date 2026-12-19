import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import type { INestApplicationContext } from '@nestjs/common';
import { ConnectionPool, MAX, NVarChar, type config } from 'mssql';
import {
  Column,
  getMssqlTable,
  Table,
  TableFactory,
  type MssqlTable,
} from '../src/index';
import { bootstrap } from './helpers';

// Runs only against a real SQL Server: see "Tests" in the README
const host = process.env.MSSQL_TEST_HOST;

const MAIN = 'orm_e2e_main';
const ARCHIVE = 'orm_e2e_archive';

@Table({ name: 'shop.products' })
class Product {
  @Column() id!: number;
  @Column() name!: string;
  @Column({ name: 'in_stock' }) inStock!: boolean;
  @Column() stock!: bigint;
  @Column({ name: 'added_at' }) addedAt!: Date;
  @Column({ type: NVarChar(MAX) }) description?: string | null;
}

@Table()
class Book {
  @Column() title!: string;
}

const ProductTable = TableFactory.createForClass(Product);
const BookTable = TableFactory.createForClass(Book);

const product = (id: number): Product => ({
  id,
  name: `product ${id}`,
  inStock: id % 2 === 0,
  stock: 9007199254740993n,
  addedAt: new Date(Date.UTC(2026, 0, id)),
  description: id === 1 ? null : 'x'.repeat(5000),
});

function serverConfig(database?: string): config {
  return {
    server: host ?? '',
    port: Number(process.env.MSSQL_TEST_PORT ?? 1433),
    user: process.env.MSSQL_TEST_USER ?? 'sa',
    password: process.env.MSSQL_TEST_PASSWORD ?? '',
    ...(database ? { database } : {}),
    options: { trustServerCertificate: true },
  };
}

describe(
  'with SQL Server',
  { skip: !host && 'MSSQL_TEST_HOST is not set' },
  () => {
    let admin: ConnectionPool;
    let app: INestApplicationContext;
    let products: MssqlTable<Product>;
    let books: MssqlTable<Book>;

    const count = async (path: string): Promise<number> =>
      (
        await admin
          .request()
          .query<{ n: number }>(`SELECT COUNT(*) AS n FROM ${path}`)
      ).recordset[0].n;
    const exists = async (path: string): Promise<boolean> =>
      (
        await admin
          .request()
          .input('path', path)
          .query(`SELECT OBJECT_ID(@path) AS id`)
      ).recordset[0].id !== null;

    before(async () => {
      admin = await new ConnectionPool(serverConfig()).connect();
      for (const database of [MAIN, ARCHIVE]) {
        await admin.request().batch(`
        IF DB_ID('${database}') IS NOT NULL
          BEGIN ALTER DATABASE [${database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [${database}]; END;
        CREATE DATABASE [${database}];`);
        await admin
          .request()
          .batch(`EXEC [${database}].sys.sp_executesql N'CREATE SCHEMA shop'`);
      }

      app = await bootstrap(
        [
          { name: 'products', table: ProductTable },
          { name: 'books', table: BookTable },
        ],
        { useFactory: () => ({ config: serverConfig(MAIN) }) },
      );
      products = app.get(getMssqlTable('products'));
      books = app.get(getMssqlTable('books'));
    });

    after(async () => {
      await app?.close();
      for (const database of [MAIN, ARCHIVE]) {
        await admin
          ?.request()
          .batch(
            `ALTER DATABASE [${database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [${database}];`,
          );
      }
      await admin?.close();
    });

    it('creates the table and inserts each row once', async () => {
      await products.insert([product(1), product(2)]).exec();
      const result = await products.insert(product(3)).exec();

      assert.equal(result.rowsAffected, 1);
      assert.equal(await count(`[${MAIN}].[shop].[products]`), 3);

      const { recordset } = await admin
        .request()
        .query(`SELECT * FROM [${MAIN}].[shop].[products] WHERE id = 2`);
      assert.deepEqual(
        { ...recordset[0], description: recordset[0].description.length },
        {
          id: 2,
          name: 'product 2',
          in_stock: true,
          stock: '9007199254740993',
          added_at: new Date(Date.UTC(2026, 0, 2)),
          description: 5000,
        },
      );
    });

    it('does not create the table for an empty insert', async () => {
      assert.deepEqual(await books.insert([]).exec(), { rowsAffected: 0 });
      assert.equal(await exists(`[${MAIN}]..[book]`), false);
    });

    it('writes to another database with withDatabase(), and only there', async () => {
      await products
        .withDatabase(ARCHIVE)
        .insert([product(4), product(5)])
        .exec();
      await books.withDatabase(ARCHIVE).insert({ title: 'A' }).exec();
      await books.withDatabase(ARCHIVE).insert({ title: 'B' }).exec();

      assert.equal(await count(`[${ARCHIVE}].[shop].[products]`), 2);
      assert.equal(await count(`[${ARCHIVE}].[dbo].[book]`), 2);
      assert.equal(await count(`[${MAIN}].[shop].[products]`), 3);
      assert.equal(await exists(`[${MAIN}]..[book]`), false);

      await books.withDatabase(ARCHIVE).table.drop();
      assert.equal(await exists(`[${ARCHIVE}].[dbo].[book]`), false);
    });

    it('drops the table of its own schema only', async () => {
      await admin
        .request()
        .batch(`CREATE TABLE [${MAIN}].[dbo].[products] (id INT)`);

      await products.table.drop();

      assert.equal(await exists(`[${MAIN}].[shop].[products]`), false);
      assert.equal(await exists(`[${MAIN}].[dbo].[products]`), true);
      assert.equal(await exists(`[${ARCHIVE}].[shop].[products]`), true);
    });
  },
);
