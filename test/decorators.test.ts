import assert from 'node:assert/strict';
import { afterEach, beforeEach, describe, it, mock } from 'node:test';
import type { INestApplicationContext } from '@nestjs/common';
import { Decimal } from 'mssql';
import {
  Column,
  getMssqlTable,
  Table,
  TableFactory,
  type MssqlTable,
} from '../src/index';
import { bootstrap, fakeSqlServer, type FakeSqlServer } from './helpers';

class Author {}

describe('decorators', () => {
  let server: FakeSqlServer;
  let app: INestApplicationContext | undefined;

  beforeEach(() => {
    server = fakeSqlServer();
  });

  afterEach(async () => {
    await app?.close();
    app = undefined;
    mock.restoreAll();
  });

  /** The `create table` statement mssql would send for the first insert of the class. */
  async function declare<T>(target: new () => T, row: T): Promise<string> {
    app = await bootstrap([
      { name: 'probe', table: TableFactory.createForClass(target) },
    ]);
    await app.get<MssqlTable<T>>(getMssqlTable('probe')).insert(row).exec();
    return server.bulks[0].declare;
  }

  it('names the table and the columns after the class and properties, in lower case', async () => {
    @Table()
    class LoanRecord {
      @Column() bookId!: number;
      @Column({ name: 'ReturnedOn' }) returnedOn!: Date;
    }

    assert.equal(
      await declare(LoanRecord, { bookId: 1, returnedOn: new Date() }),
      'create table [loanrecord] ([bookid] int null, [ReturnedOn] datetime2 (7) null)',
    );
  });

  it('uses the class name when the class has no @Table()', async () => {
    class Shelf {
      @Column() label!: string;
    }

    assert.match(
      await declare(Shelf, { label: 'A' }),
      /^create table \[shelf\] /,
    );
  });

  it('takes an explicit type over the inferred one', async () => {
    @Table({ name: 'prices' })
    class Price {
      @Column({ type: Decimal(10, 2) }) amount!: number;
    }

    assert.equal(
      await declare(Price, { amount: 9.99 }),
      'create table [prices] ([amount] decimal (10, 2) null)',
    );
  });

  describe('with a subclass', () => {
    @Table({ name: 'items' })
    class Item {
      @Column() id!: number;
    }
    class PricedItem extends Item {
      @Column() price!: number;
    }

    it('keeps the columns of the subclass out of its parent class', async () => {
      assert.equal(
        await declare(Item, { id: 1 }),
        'create table [items] ([id] int null)',
      );
    });

    it('gives the subclass the parent columns, and its own table name', async () => {
      assert.equal(
        await declare(PricedItem, { id: 1, price: 2 }),
        'create table [priceditem] ([id] int null, [price] int null)',
      );
    });
  });

  it('infers bigint and Date without calling their constructors', () => {
    assert.doesNotThrow(() => {
      class Counter {
        @Column() total!: bigint;
        @Column() at!: Date;
      }
      return Counter;
    });
  });

  it('asks for a type when it cannot infer one', () => {
    assert.throws(
      () => {
        class Review {
          @Column() author!: Author;
        }
        return Review;
      },
      {
        name: 'TypeError',
        message:
          /cannot infer the SQL type of Review\.author from Author: pass one/,
      },
    );
    assert.throws(() => {
      class Review {
        @Column() tags!: string[];
      }
      return Review;
    }, /cannot infer the SQL type of Review\.tags from Array/);
    assert.throws(() => {
      class Review {
        @Column() note!: string | null;
      }
      return Review;
    }, /cannot infer the SQL type of Review\.note from Object/);
  });

  it('rejects names SQL Server or mssql cannot take', () => {
    assert.throws(() => Table({ name: '' })(class {}), TypeError);
    assert.throws(() => Table({ name: 'a.b.c.d' })(class {}), TypeError);
    assert.throws(
      () => Table({ name: '#scratch' })(class {}),
      /temporary tables are not supported/,
    );
    assert.throws(
      () => Column({ name: 'a]b' })(new (class {})(), 'x'),
      /'\]' is not supported/,
    );
    assert.throws(
      () => Column({ name: 'x'.repeat(129) })(new (class {})(), 'x'),
      TypeError,
    );
    assert.throws(
      () => Column()(new (class {})(), Symbol('x')),
      /a column must be a string property/,
    );
  });
});
