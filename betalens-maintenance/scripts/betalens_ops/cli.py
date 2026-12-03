"""Explicit maintenance CLI, separate from normal ingestion commands."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

from betalens_db_manager.config import Settings
from betalens_db_manager.manager import DatabaseManagerService
from betalens_db_manager.util import dumps


def main(argv=None):
    parser = argparse.ArgumentParser(description="Betalens maintenance tools")
    parser.add_argument("--env", type=Path, help="External private environment file")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser('migration-preview',help='只读盘点两库物理类型、可空性与待迁移字段，不执行DDL')
    repartition = commands.add_parser('ch-repartition', help='预检或在维护窗口重建 ClickHouse 交易日分区')
    repartition.add_argument('action', choices=['preview', 'apply', 'rollback'])
    repartition.add_argument('--token', help='预检返回的迁移令牌')
    repartition.add_argument('--readers-stopped', action='store_true', help='确认查询、同步和外部写入已停止')
    repair=commands.add_parser('mapping-repair',help='预览或发布逐列生产规则和已核对的映射修复；不执行DDL或补写')
    repair.add_argument('action',choices=['preview','apply'])
    repair.add_argument('--plan',type=Path,help='预览输出文件或要确认的计划文件')
    repair.add_argument('--token',help='预览内容令牌；发布必须提供')
    commands.add_parser('historical-repair-preview',help='只读生成历史错误值及待迁移列的修正建议')
    credential_scan=commands.add_parser("credentials-audit", help="只读盘点当前配置和任务中的旧凭据位置及迁移建议")
    credential_scan.add_argument('--max-values',type=int,default=2000000)
    credential_scan.add_argument('--max-seconds',type=float,default=60)
    rebuild = commands.add_parser("rebuild", help="预览或确认删除旧表并重建统一 canonical 结构")
    rebuild.add_argument("--dry-run", action="store_true", help="只输出盘点，不执行删除（默认行为）")
    rebuild.add_argument("--confirm-drop", action="store_true", help="确认删除目标库旧 schema/table")
    args = parser.parse_args(argv)
    if args.command == "credentials-audit":
        # The normal service constructor seeds YAML and SQLite ledger records.
        # This command must not initialize it or print configuration exceptions,
        # which can themselves contain credential values.
        try:
            from .credential_audit import audit_credentials
            print(dumps(audit_credentials(Settings.from_env(args.env),max_values=args.max_values,max_seconds=args.max_seconds)))
            return 0
        except Exception:
            print(dumps({"error": "凭据审计初始化失败；请检查配置路径和权限"}), file=sys.stderr)
            return 1
    settings = Settings.from_env(args.env)
    service = None
    try:
        service = DatabaseManagerService(settings)
        result = None
        if args.command == 'migration-preview':
            from .deployment_preview import migration_preview
            result=migration_preview(service)
        elif args.command == 'ch-repartition':
            from .ch_repartition import execute, preview
            if args.action == 'preview':
                result = preview(service)
            else:
                if not args.token or not args.readers_stopped:
                    raise ValueError('迁移需要预检 --token 和 --readers-stopped')
                result = execute(service, args.token, rollback=args.action == 'rollback')
        elif args.command=='mapping-repair':
            from .config_migration import preview,apply
            if args.action=='preview':
                result=preview(service)
                if args.plan:
                    from betalens_db_manager.private import atomic_private
                    atomic_private(args.plan,dumps(result))
                    result={k:v for k,v in result.items() if k!='files'}|{'files':[{'path':v['path'],'changes':v['changes']} for v in result['files']],'plan':str(args.plan)}
            else:
                if not args.plan or not args.token:raise ValueError('发布需要--plan和--token')
                result=apply(service,json.loads(args.plan.read_text()),args.token)
        elif args.command=='historical-repair-preview':
            from .deployment_preview import historical_repair_preview
            result=historical_repair_preview(service)
        elif args.command == "rebuild":
            from .migration import rebuild as rebuild_databases
            result = rebuild_databases(service, args.confirm_drop)
        if result is not None:
            from betalens_db_manager.security import public_data
            print(dumps(public_data(result, service.settings, service.sources.values.values())))
        return 0
    except Exception as exc:
        from betalens_db_manager.security import safe_error
        from betalens_db_manager.util import now
        print(dumps({"at": now(), "command": args.command, "exception": type(exc).__name__,
                     "error": service.safe_error(exc) if service else safe_error(exc, settings)}), file=sys.stderr)
        return 1
