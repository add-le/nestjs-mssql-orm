import assert from 'node:assert/strict';
import { afterEach, beforeEach, describe, it, mock } from 'node:test';
import { Injectable, Module } from '@nestjs/common';
import type { config, ConnectionPool } from 'mssql';
import {
  Column,
  getMssqlTable,
  InjectTable,
  MSSQL_CONNECTION,
  MssqlModule,
  Table,
  TableFactory,
  type MssqlTable,
} from '../src/index';
import { bootstrap, fakeSqlServer, type FakeSqlServer } from './helpers';

@Table({ name: 'orders' })
class Order {
  @Column() id!: number;
}

@Table({ name: 'customers' })
class Customer {
  @Column() id!: number;
}

const OrderTable = TableFactory.createForClass(Order);
const CustomerTable = TableFactory.createForClass(Customer);

const SETTINGS = Symbol('SETTINGS');

@Module({
  providers: [
    {
      provide: SETTINGS,
      useValue: { server: 'sql.example.test', database: 'shop' },
    },
  ],
  exports: [SETTINGS],
})
class SettingsModule {}

describe('MssqlModule', () => {
  let server: FakeSqlServer;

  beforeEach(() => {
    server = fakeSqlServer();
  });

  afterEach(() => {
    mock.restoreAll();
  });

  it('opens one pool, shared by every table, and closes it on shutdown', async () => {
    const app = await bootstrap([
      { name: 'orders', table: OrderTable },
      { name: 'customers', table: CustomerTable },
    ]);
    const pool = app.get<ConnectionPool>(MSSQL_CONNECTION);

    await app
      .get<MssqlTable<Order>>(getMssqlTable('orders'))
      .insert({ id: 1 })
      .exec();
    await app
      .get<MssqlTable<Customer>>(getMssqlTable('customers'))
      .insert({ id: 1 })
      .exec();

    assert.equal(server.connects, 1);
    assert.deepEqual(
      server.bulks.map((bulk) => bulk.pool),
      [pool, pool],
    );

    await app.close();
    assert.equal(server.closes, 1);
  });

  it('injects a table into the service of a feature module', async () => {
    @Injectable()
    class OrderService {
      constructor(@InjectTable('orders') readonly orders: MssqlTable<Order>) {}
    }

    @Module({
      imports: [MssqlModule.forFeature({ name: 'orders', table: OrderTable })],
      providers: [OrderService],
    })
    class OrderModule {}

    const app = await bootstrap([], undefined, [OrderModule]);
    await app.get(OrderService).orders.insert({ id: 1 }).exec();

    assert.equal(server.connects, 1);
    assert.equal(server.bulks.length, 1);
    assert.equal(server.bulks[0].pool, app.get(MSSQL_CONNECTION));
    await app.close();
  });

  it('does not start when the connection fails', async () => {
    server.failConnect = new Error('Login failed for user');

    await assert.rejects(
      bootstrap([{ name: 'orders', table: OrderTable }]),
      /Login failed for user/,
    );
  });

  it('does not start when SQL Server cannot be reached', async () => {
    mock.restoreAll(); // the real mssql package, against a closed port

    await assert.rejects(
      bootstrap([], {
        useFactory: () => ({
          config: {
            server: '127.0.0.1',
            port: 1,
            connectionTimeout: 2000,
            options: { trustServerCertificate: true },
          },
        }),
      }),
      /Failed to connect to 127\.0\.0\.1:1/,
    );
  });

  it('does not start without a config', async () => {
    await assert.rejects(
      bootstrap([], { useFactory: () => ({}) as never }),
      /useFactory must return \{ config \}/,
    );
  });

  it('resolves the dependencies of useFactory from its imports', async () => {
    const app = await bootstrap([], {
      imports: [SettingsModule],
      inject: [SETTINGS],
      useFactory: (settings: { server: string; database: string }) => ({
        config: { ...settings, user: 'app', password: 'secret' },
      }),
    });

    // mssql keeps the config it was given on the pool, without declaring it
    const { config } = app.get<ConnectionPool & { config: config }>(
      MSSQL_CONNECTION,
    );
    assert.equal(config.server, 'sql.example.test');
    assert.equal(config.database, 'shop');
    await app.close();
  });

  it('only registers tables made by TableFactory', () => {
    assert.throws(
      () => MssqlModule.forFeature({ name: 'orders', table: {} as MssqlTable }),
      /must come from TableFactory\.createForClass\(\)/,
    );
  });
});
