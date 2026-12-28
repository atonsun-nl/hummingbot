from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError, OperationalError

from hummingbot.client.config.client_config_map import ClientConfigMap
from hummingbot.client.config.config_helpers import ClientConfigAdapter
from hummingbot.model.db_migration.transformations import (
    AddFundingPaymentIdentity,
    AddTradeFeeInQuote,
    AddXEMMPositionBucket,
    ConvertPriceAndAmountColumnsToBigint,
    MakeFundingPaymentRateNullable,
)
from hummingbot.model.funding_payment import FundingPayment
from hummingbot.model.position import Position
from hummingbot.model.sql_connection_manager import SQLConnectionManager, SQLConnectionType


class ConvertPriceAndAmountColumnsToBigintTests(TestCase):

    def test_name(self):
        self.assertEqual("ConvertPriceAndAmountColumnsToBigint", ConvertPriceAndAmountColumnsToBigint(self).name)

    def test_to_version(self):
        self.assertEqual(20220130, ConvertPriceAndAmountColumnsToBigint(self).to_version)

    def test_apply_changes_trade_fill_and_order_tables(self):
        executed_queries = []
        mock = MagicMock()
        mock.engine.execute.side_effect = lambda query: executed_queries.append(query)

        ConvertPriceAndAmountColumnsToBigint(migrator=self).apply(mock)

        self.assertIn("create table Order_dg_tmp", executed_queries[0])
        self.assertIn("CAST(amount * 1000000 AS INTEGER)", executed_queries[1])
        self.assertIn("CAST(price * 1000000 AS INTEGER", executed_queries[1])
        self.assertEqual('drop table "Order";', executed_queries[2])
        self.assertEqual('alter table Order_dg_tmp rename to "Order";', executed_queries[3])

        self.assertIn("create table TradeFill_dg_tmp", executed_queries[8])
        self.assertNotIn("id INTEGER", executed_queries[8])
        self.assertIn("constraint TradeFill_pk", executed_queries[8])
        self.assertIn("primary key (market, order_id, exchange_trade_id)", executed_queries[8])
        self.assertIn("CAST(amount * 1000000 AS INTEGER)", executed_queries[9])
        self.assertIn("CAST(price * 1000000 AS INTEGER", executed_queries[9])
        self.assertEqual('drop table TradeFill;', executed_queries[10])
        self.assertEqual('alter table TradeFill_dg_tmp rename to TradeFill;', executed_queries[11])


class AddTradeFeeInQuoteTests(TestCase):
    def test_name(self):
        self.assertEqual("AddTradeFeeInQuote", AddTradeFeeInQuote(self).name)

    def test_to_version(self):
        self.assertEqual(20230516, AddTradeFeeInQuote(self).to_version)


class AddXEMMPositionBucketTests(TestCase):
    def test_upgrade_preserves_legacy_position_and_can_run_twice(self):
        with TemporaryDirectory() as temporary:
            db_path = str(Path(temporary) / "positions.sqlite")
            engine = create_engine(f"sqlite:///{db_path}")
            try:
                with engine.begin() as connection:
                    Position.__table__.create(connection)
                    connection.exec_driver_sql('ALTER TABLE "Position" DROP COLUMN xemm_bucket')
                    connection.exec_driver_sql(
                        'INSERT INTO "Position" (id, controller_id, connector_name, side, trading_pair, timestamp, '
                        'volume_traded_quote, amount, breakeven_price, unrealized_pnl_quote, realized_pnl_quote, '
                        'cum_fees_quote) VALUES (\'legacy\', \'main\', \'maker\', \'BUY\', \'TEST-USDC\', '
                        '1, 100000000, 1000000, 100000000, 0, 0, 30000)'
                    )
                    connection.exec_driver_sql('CREATE TABLE "Metadata" (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
                    connection.exec_driver_sql('INSERT INTO "Metadata" VALUES (\'local_db_version\', \'2026102501\')')
            finally:
                engine.dispose()
            manager = SQLConnectionManager(
                ClientConfigAdapter(ClientConfigMap()), SQLConnectionType.TRADE_FILLS, db_path=db_path
            )
            try:
                AddXEMMPositionBucket(self).apply(manager)
                with manager.get_new_session() as session:
                    row = session.query(Position).one()
                    self.assertEqual("legacy", row.id)
                    self.assertEqual("100", str(row.volume_traded_quote))
                    self.assertIsNone(row.xemm_bucket)
                    self.assertEqual(manager.LOCAL_DB_VERSION_VALUE, manager.get_local_db_version(session).value)
            finally:
                manager.engine.dispose()


class MakeFundingPaymentRateNullableTests(TestCase):
    def test_identity_migration_preserves_nullable_legacy_rows_and_scopes_payment_ids(self):
        with TemporaryDirectory() as task_temp:
            db_path = str(Path(task_temp) / "payments.sqlite")
            engine = create_engine(f"sqlite:///{db_path}")
            with engine.begin() as connection:
                connection.exec_driver_sql(
                    'CREATE TABLE "FundingPayment" (timestamp BIGINT NOT NULL PRIMARY KEY, '
                    'config_file_path TEXT NOT NULL, market TEXT NOT NULL, rate FLOAT, '
                    'symbol TEXT NOT NULL, amount FLOAT NOT NULL)'
                )
                connection.exec_driver_sql(
                    'INSERT INTO "FundingPayment" VALUES (1000, \'config\', \'bitfinex_perpetual\', '
                    'NULL, \'BTC-USDT\', -2.5)'
                )
                connection.exec_driver_sql('CREATE TABLE "Metadata" (key TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL)')
                connection.exec_driver_sql('INSERT INTO "Metadata" VALUES (\'local_db_version\', \'20261025\')')
            engine.dispose()
            manager = SQLConnectionManager(
                ClientConfigAdapter(ClientConfigMap()), SQLConnectionType.TRADE_FILLS, db_path=db_path
            )
            try:
                self.assertEqual(["id"], inspect(manager.engine).get_pk_constraint("FundingPayment")["constrained_columns"])
                with manager.get_new_session() as session, session.begin():
                    legacy = session.query(FundingPayment).one()
                    self.assertEqual(-2.5, legacy.amount)
                    self.assertIsNone(legacy.rate)
                    self.assertIsNone(legacy.payment_id)
                    for config, market, symbol, payment_id in (
                        ("config", "bitfinex_perpetual", "BTC-USDT", "1"),
                        ("config", "bitfinex_perpetual", "BTC-USDT", "2"),
                        ("config", "bitfinex_perpetual", "ETH-USDT", "1"),
                        ("other_config", "bitfinex_perpetual", "BTC-USDT", "1"),
                        ("config", "other_market", "BTC-USDT", "1"),
                    ):
                        session.add(FundingPayment(timestamp=1000, config_file_path=config, market=market,
                                                   symbol=symbol, payment_id=payment_id, rate=None, amount=-1))
                with self.assertRaises(IntegrityError):
                    with manager.get_new_session() as session, session.begin():
                        session.add(FundingPayment(timestamp=2000, config_file_path="config", market="bitfinex_perpetual",
                                                   symbol="BTC-USDT", payment_id="1", rate=None, amount=-1))
                AddFundingPaymentIdentity(self).apply(manager)
                with manager.get_new_session() as session:
                    self.assertEqual(6, session.query(FundingPayment).count())
            finally:
                manager.engine.dispose()

    def test_failed_copy_aborts_startup_preserves_database_and_allows_retry(self):
        with TemporaryDirectory() as task_temp:
            db_path = str(Path(task_temp) / "payments.sqlite")
            engine = create_engine(f"sqlite:///{db_path}")
            with engine.begin() as connection:
                connection.exec_driver_sql(
                    'CREATE TABLE "FundingPayment" (timestamp BIGINT NOT NULL PRIMARY KEY, '
                    'config_file_path TEXT NOT NULL, market TEXT NOT NULL, rate FLOAT NOT NULL, '
                    'symbol TEXT NOT NULL, amount FLOAT NOT NULL)'
                )
                connection.exec_driver_sql(
                    'INSERT INTO "FundingPayment" VALUES (1000, \'config\', \'bitfinex_perpetual\', '
                    '0.0001, \'BTC-USDT\', -2.5)'
                )
                connection.exec_driver_sql('CREATE TABLE "Metadata" (key TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL)')
                connection.exec_driver_sql('INSERT INTO "Metadata" VALUES (\'local_db_version\', \'20230516\')')
            engine.dispose()

            def fail_copy(conn, cursor, statement, parameters, context, executemany):
                if statement.startswith('INSERT INTO "FundingPayment_nullable_rate"'):
                    raise OperationalError(statement, parameters, RuntimeError("injected copy failure"))

            config = ClientConfigAdapter(ClientConfigMap())
            with patch.object(SQLConnectionManager, "_scm_trade_fills_instance", None), patch(
                "hummingbot.model.sql_connection_manager.data_path", return_value=task_temp
            ):
                event.listen(Engine, "before_cursor_execute", fail_copy)
                try:
                    with self.assertRaisesRegex(RuntimeError, "Database migration failed.*startup aborted"):
                        SQLConnectionManager.get_trade_fills_instance(config, db_name="payments")
                    self.assertIsNone(SQLConnectionManager._scm_trade_fills_instance)
                finally:
                    event.remove(Engine, "before_cursor_execute", fail_copy)

                backups = list(Path(task_temp).glob("payments.sqlite.backup_*"))
                self.assertTrue(backups)
                for preserved_path in [Path(db_path), *backups]:
                    preserved_engine = create_engine(f"sqlite:///{preserved_path}")
                    try:
                        rate_column = next(
                            column for column in inspect(preserved_engine).get_columns("FundingPayment")
                            if column["name"] == "rate"
                        )
                        self.assertFalse(rate_column["nullable"])
                        with preserved_engine.connect() as connection:
                            self.assertEqual(
                                [(1000, 0.0001, -2.5)],
                                connection.exec_driver_sql('SELECT timestamp, rate, amount FROM "FundingPayment"').all(),
                            )
                            self.assertEqual("20230516", connection.exec_driver_sql(
                                'SELECT value FROM "Metadata" WHERE key = \'local_db_version\''
                            ).scalar_one())
                    finally:
                        preserved_engine.dispose()

                # Retrying after the fault is removed must publish a usable, migrated manager.
                manager = SQLConnectionManager.get_trade_fills_instance(config, db_name="payments")
                try:
                    with manager.get_new_session() as session, session.begin():
                        self.assertEqual(SQLConnectionManager.LOCAL_DB_VERSION_VALUE,
                                         manager.get_local_db_version(session).value)
                        self.assertEqual(1, session.query(FundingPayment).count())
                        session.add(FundingPayment(
                            timestamp=2000, config_file_path="config", market="bitfinex_perpetual",
                            rate=None, symbol="BTC-USDT", amount=-3.0,
                        ))
                    with manager.get_new_session() as session:
                        self.assertEqual(2, session.query(FundingPayment).count())
                        self.assertIsNone(session.query(FundingPayment).filter_by(timestamp=2000).one().rate)
                finally:
                    manager.engine.dispose()

    def test_existing_database_is_migrated_without_losing_payments_or_indexes(self):
        with TemporaryDirectory() as task_temp:
            db_path = str(Path(task_temp) / "payments.sqlite")
            engine = create_engine(f"sqlite:///{db_path}")
            with engine.begin() as connection:
                connection.exec_driver_sql(
                    'CREATE TABLE "FundingPayment" (timestamp BIGINT NOT NULL PRIMARY KEY, '
                    'config_file_path TEXT NOT NULL, market TEXT NOT NULL, rate FLOAT NOT NULL, '
                    'symbol TEXT NOT NULL, amount FLOAT NOT NULL)'
                )
                connection.exec_driver_sql(
                    'CREATE INDEX fp_config_timestamp_index ON "FundingPayment" (config_file_path, timestamp)'
                )
                connection.exec_driver_sql(
                    'CREATE INDEX fp_market_trading_pair_timestamp_index ON "FundingPayment" (market, symbol, timestamp)'
                )
                connection.exec_driver_sql(
                    'INSERT INTO "FundingPayment" VALUES (1000, \'config\', \'bitfinex_perpetual\', '
                    '0.0001, \'BTC-USDT\', -2.5)'
                )
                connection.exec_driver_sql('CREATE TABLE "Metadata" (key TEXT NOT NULL PRIMARY KEY, value TEXT NOT NULL)')
                connection.exec_driver_sql('INSERT INTO "Metadata" VALUES (\'local_db_version\', \'20230516\')')
            engine.dispose()

            manager = SQLConnectionManager(
                ClientConfigAdapter(ClientConfigMap()), SQLConnectionType.TRADE_FILLS, db_path=db_path
            )
            try:
                inspector = inspect(manager.engine)
                rate_column = next(column for column in inspector.get_columns("FundingPayment") if column["name"] == "rate")
                self.assertTrue(rate_column["nullable"])
                self.assertEqual(
                    {"fp_config_timestamp_index", "fp_market_trading_pair_timestamp_index"},
                    {index["name"] for index in inspector.get_indexes("FundingPayment")},
                )
                with manager.get_new_session() as session, session.begin():
                    previous = session.query(FundingPayment).one()
                    self.assertEqual(-2.5, previous.amount)
                    self.assertEqual(0.0001, previous.rate)
                    self.assertEqual(SQLConnectionManager.LOCAL_DB_VERSION_VALUE, manager.get_local_db_version(session).value)
                    session.add(FundingPayment(
                        timestamp=2000, config_file_path="config", market="bitfinex_perpetual",
                        rate=None, symbol="BTC-USDT", amount=-3.0,
                    ))
                with manager.get_new_session() as session:
                    payments = session.query(FundingPayment).order_by(FundingPayment.timestamp).all()
                    self.assertEqual(2, len(payments))
                    self.assertIsNone(payments[1].rate)
                    self.assertEqual(-3.0, payments[1].amount)
                self.assertTrue(list(Path(task_temp).glob("payments.sqlite.backup_*")))
                # Already migrated schemas must not be rebuilt again.
                MakeFundingPaymentRateNullable(self).apply(manager)
                with manager.get_new_session() as session:
                    self.assertEqual(2, session.query(FundingPayment).count())
            finally:
                manager.engine.dispose()
