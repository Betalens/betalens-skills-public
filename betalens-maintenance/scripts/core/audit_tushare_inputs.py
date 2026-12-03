"""Read-only real-database checks of every runnable dependency combination."""
from __future__ import annotations
import importlib
import json
from pathlib import Path
import sys

import os

# Factor templates are source files, selected explicitly outside this skill.
ROOT = Path(os.environ.get("BETALENS_FACTOR_ROOT", Path(__file__).resolve().parents[4] / "betalens-factor"))
if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))

from factor_runtime.tushare_pipeline import catalog, readonly_connection


def main():
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",required=True)
    parser.add_argument("--codes",nargs="+",default=["000001.SZ","000002.SZ","000651.SZ","600519.SH"])
    args=parser.parse_args()
    from betalens.datafeed import get_absolute_trade_days
    dates=["2026-05-06","2026-09-01","2026-11-02"]
    calendar=get_absolute_trade_days("2017-01-01","2026-11-06","D")
    results=[]
    for entry in catalog():
        if entry["status"]=="blocked":
            results.append({"factor":entry["name"],"status":"blocked","reason":entry["blocked_reason"]})
            continue
        module=importlib.import_module(f"{entry['category']}.factor_template_{entry['category']}")
        try:
            result=module.query_business_data(args.codes,dates,entry["name"],entry["parameters"],trade_days=calendar)
            item={"factor":entry["name"],"status":"passed","non_null":int(result.values.notna().sum().sum()),
                  "input_statuses":result.diagnostics.status.value_counts().to_dict() if "status" in result.diagnostics else {},
                  "metadata":result.metadata}
            assert result.values.index.is_unique and result.values.columns.is_unique
        except Exception as exc:
            item={"factor":entry["name"],"status":"failed","error":f"{type(exc).__name__}: {exc}"}
        results.append(item)
        print(item["factor"],item["status"],item.get("non_null",item.get("error")),flush=True)
    out=Path(args.output);out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps({"query_dates":dates,"codes":args.codes,"results":results},ensure_ascii=False,indent=2,default=str)+"\n")
    if any(r["status"]=="failed" for r in results):raise SystemExit(1)


if __name__=="__main__":main()
