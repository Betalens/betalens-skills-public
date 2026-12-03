from betalens_db_manager.canonical import CanonicalTable


def row(announcement="2026-10-20", **updates):
    result = dict(security_code="510300.SH", nav_date="2026-10-16", announcement_date=announcement,
                  unit_nav="1.20", accum_nav="2.30", accum_div=None, net_asset="1000",
                  total_netasset="2000", adj_nav="2.31", event_date="2026-10-16",
                  available_at="2026-10-20T16:00:00Z", availability_basis="announcement_inferred",
                  downloaded_at="2026-10-21T00:00:00Z", import_task_id="first", source_row_no=1,
                  source_name="tushare", source_record_hash="first", mapping_version="old")
    result.update(updates)
    return result


def key_spec():
    return CanonicalTable('key_probe','查重测试','隔离测试','每键一行',(
        {'name':'code','type':'text','nullable':False},
        {'name':'trade_date','type':'date','nullable':False},
        {'name':'event_date','type':'date','nullable':False},
        {'name':'amount','type':'numeric','precision':28,'scale':8,'nullable':True},
    ),('code','trade_date'))


"""Provision dedicated writers only for disposable integration databases."""
from dataclasses import replace
import secrets,uuid
from betalens_db_manager.clickhouse import ClickHouse
from betalens_db_manager.storage import Postgres


def configure_writer(service):
    original=service.settings
    assert original.ch_database.startswith(('manager_test_','infra_test_','browser_test_','tushare_test_'))
    admin=ClickHouse(replace(original,ch_writer_mode='disabled'))
    admin.execute(f'CREATE DATABASE IF NOT EXISTS {admin.table("placeholder").split(".")[0]}')
    user='test_writer_'+uuid.uuid4().hex[:12];password=secrets.token_urlsafe(32)
    from betalens_db_manager.security import remember_secrets
    remember_secrets(password)
    import ipaddress
    address=ipaddress.ip_address(admin.execute('SELECT toString(address) FROM system.processes WHERE query_id=currentQueryID() FORMAT TSVRaw'))
    address=getattr(address,'ipv4_mapped',None) or address
    admin.execute(f'CREATE USER `{user}` IDENTIFIED WITH sha256_password BY {admin._literal(password)} HOST IP {admin._literal(str(address))}')
    try:
        admin.execute(f'GRANT SELECT,INSERT,ALTER,CREATE DATABASE,CREATE TABLE,DROP TABLE,TRUNCATE,OPTIMIZE ON `{original.ch_database}`.* TO `{user}`')
        admin.execute(f'GRANT SYSTEM MERGES ON `{original.ch_database}`.* TO `{user}`')
        admin.execute(f'GRANT SELECT ON system.* TO `{user}`')
        admin.execute(f'GRANT SHOW ACCESS ON *.* TO `{user}`')
        settings=replace(original,ch_user=user,ch_password=password,ch_writer_mode='local_dedicated')
        service.settings=settings;service.pg=Postgres(settings);service.ch=ClickHouse(settings)
        service.ch.write_coordinator.verify(service.ch)
    except BaseException:
        admin.execute(f'DROP USER IF EXISTS `{user}`')
        admin.execute(f'DROP DATABASE IF EXISTS `{original.ch_database}`');raise
    def cleanup():
        service.ch=admin;service.settings=original;service.pg=Postgres(original)
        admin.execute(f'DROP USER IF EXISTS `{user}`')
    return cleanup


import os
import pytest
from betalens_db_manager import DatabaseManagerService, Settings


@pytest.fixture
def live_manager(tmp_path):
    if os.environ.get('BETALENS_MAINTENANCE_INTEGRATION') != '1':
        pytest.skip('requires explicitly enabled disposable PG/CH databases')
    base = Settings.from_env(os.environ['BETALENS_MAINTENANCE_TEST_ENV'])
    suffix = uuid.uuid4().hex[:10]
    settings = replace(base, config_dir=tmp_path / 'config', state_dir=tmp_path / 'state',
                       archive_dir=None, env_file=None, pg_database='manager_test_' + suffix,
                       ch_database='manager_test_' + suffix)
    assert settings.pg_database != base.pg_database and settings.ch_database != base.ch_database
    service = DatabaseManagerService(settings)
    cleanup = configure_writer(service)
    try:
        yield service
    finally:
        cleanup()
        service.ch.execute(f'DROP DATABASE IF EXISTS `{settings.ch_database}`')
        import psycopg2
        from psycopg2 import sql
        connection = psycopg2.connect(**settings.pg('postgres'))
        try:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute(sql.SQL('DROP DATABASE IF EXISTS {} WITH (FORCE)').format(sql.Identifier(settings.pg_database)))
        finally:
            connection.close()
