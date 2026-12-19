import assert from 'node:assert/strict';
import { afterEach, beforeEach, describe, it, mock } from 'node:test';
import type { INestApplicationContext } from '@nestjs/common';
import { MAX, NVarChar } from 'mssql';
import {
  Column,
  getMssqlTable,
  Table,
  TableFactory,
  type MssqlTable,
} from '../src/index';
import { bootstrap, fakeSqlServer, type FakeSqlServer } from './helpers';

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

class Note {}

const ProductTable = TableFactory.createForClass(Product);
const BookTable = TableFactory.createForClass(Book);
const NoteTable = TableFactory.createForClass(Note);

const product = (id: number): Product => ({
  id,
  name: `product ${id}`,
  inStock: true,
  stock: 10n,
  addedAt: new Date('2026-01-01T00:00:00Z'),
  description: null,
});

describe('table', () => {
  let server: FakeSqlServer;
  let app: INestApplicationContext;
  let products: MssqlTable<Product>;
  let books: MssqlTable<Book>;
  let notes: MssqlTable<Note>;

  beforeEach(async () => {
    server = fakeSqlServer();
    app = await bootstrap([
      { name: 'products', table: ProductTable },
      { name: 'books', table: BookTable },
      { name: 'notes', table: NoteTable },
    ]);
    products = app.get(getMssqlTable('products'));
    books = app.get(getMssqlTable('books'));
    notes = app.get(getMssqlTable('notes'));
  });

  afterEach(async () => {
    await app.close();
    mock.restoreAll();
  });

  describe('insert', () => {
    it('creates the table with the declared and inferred column types', async () => {
      const result = await products.insert(product(1)).exec();

      assert.deepEqual(result, { rowsAffected: 1 });
      assert.equal(server.bulks.length, 1);
      assert.equal(server.bulks[0].create, true);
      assert.equal(server.bulks[0].path, '[shop].[products]');
      assert.equal(
        server.bulks[0].declare,
        'create table [shop].[products] ([id] int null, [name] nvarchar (128) null, [in_stock] bit null, ' +
          '[stock] bigint null, [added_at] datetime2 (7) null, [description] nvarchar (MAX) null)',
      );
      assert.deepEqual(server.bulks[0].rows, [
        [1, 'product 1', true, 10n, new Date('2026-01-01T00:00:00Z'), null],
      ]);
    });

    it('sends only the rows of the current insert', async () => {
      await products.insert([product(1), product(2)]).exec();
      await products.insert(product(3)).exec();

      assert.deepEqual(
        server.bulks.map((bulk) => bulk.rows.map((row) => row[0])),
        [[1, 2], [3]],
      );
    });

    it('does not mix the rows of inserts pending at the same time', async () => {
      const first = books.insert({ title: 'A' });
      const second = books.insert({ title: 'B' });
      await Promise.all([second.exec(), first.exec()]);

      assert.deepEqual(
        server.bulks.map((bulk) => bulk.rows),
        [[['B']], [['A']]],
      );
    });

    it('resolves without calling SQL Server when there is no row', async () => {
      assert.deepEqual(await books.insert([]).exec(), { rowsAffected: 0 });
      assert.equal(server.bulks.length, 0);
    });

    it('resolves without calling SQL Server for a class without columns', async () => {
      assert.deepEqual(await notes.insert(new Note()).exec(), {
        rowsAffected: 0,
      });
      assert.equal(server.bulks.length, 0);
    });

    it('rejects when the table was not injected', async () => {
      await assert.rejects(
        BookTable.insert({ title: 'A' }).exec(),
        /Table \[book\] has no connection/,
      );
    });
  });

  describe('drop', () => {
    it('drops the table in its own schema', async () => {
      await products.table.drop();
      assert.deepEqual(
        server.queries.map((query) => query.sql),
        ['DROP TABLE IF EXISTS [shop].[products]'],
      );
    });

    it('rejects when the table was not injected', async () => {
      await assert.rejects(ProductTable.table.drop(), /has no connection/);
    });
  });

  describe('withDatabase', () => {
    it('sends every request of the returned table to that database', async () => {
      const archive = products.withDatabase('archive');
      await archive.table.drop();
      await archive.insert(product(1)).exec();
      await books.withDatabase('archive').insert({ title: 'A' }).exec();

      assert.deepEqual(
        server.queries.map((query) => query.sql),
        ['DROP TABLE IF EXISTS [archive].[shop].[products]'],
      );
      assert.deepEqual(
        server.bulks.map((bulk) => bulk.path),
        ['[archive].[shop].[products]', '[archive]..[book]'],
      );
      assert.match(
        server.bulks[0].declare,
        /^create table \[archive\]\.\[shop\]\.\[products\] /,
      );
    });

    it('leaves the table it is called on in its database', async () => {
      const archive = books.withDatabase('archive');
      await Promise.all([
        books.insert({ title: 'A' }).exec(),
        archive.insert({ title: 'B' }).exec(),
        books.table.drop(),
      ]);

      assert.deepEqual(
        server.bulks.map((bulk) => bulk.path),
        ['[book]', '[archive]..[book]'],
      );
      assert.deepEqual(
        server.queries.map((query) => query.sql),
        ['DROP TABLE IF EXISTS [book]'],
      );
    });

    it('quotes the database name, doubling any ]', async () => {
      await books.withDatabase('old]books').table.drop();
      assert.equal(
        server.queries[0].sql,
        'DROP TABLE IF EXISTS [old]]books]..[book]',
      );
    });

    it('rejects a name SQL Server cannot take', () => {
      assert.throws(() => books.withDatabase(''), TypeError);
      assert.throws(() => books.withDatabase('a\u0000b'), TypeError);
      assert.throws(() => books.withDatabase('x'.repeat(129)), TypeError);
    });
  });
});
