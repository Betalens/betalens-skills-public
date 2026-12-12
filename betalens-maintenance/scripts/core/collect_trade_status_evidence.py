"""Archive explicitly selected documents and read-only Tushare crosschecks."""
from argparse import ArgumentParser
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
import json
import subprocess
import shutil
import re

import requests

from betalens_db_manager.config import Settings
from betalens_db_manager.util import atomic_json, now
from core.probe_trade_status_anchors import Client, acquire


class Text(HTMLParser):
    def __init__(self):
        super().__init__(); self.parts = []; self.ignored = 0
    def handle_starttag(self, tag, attrs):
        if tag in {'script', 'style'}: self.ignored += 1
    def handle_endtag(self, tag):
        if tag in {'script', 'style'}: self.ignored = max(0, self.ignored - 1)
    def handle_data(self, data):
        if not self.ignored and data.strip(): self.parts.append(data.strip())


def collect(plan_path, output, settings):
    output.mkdir(parents=True, exist_ok=True)
    plan = json.loads(plan_path.read_text()); documents = []
    for document in plan.get('documents', []):
        name = document['name']
        if not name.replace('-', '').replace('_', '').isalnum():
            raise ValueError('invalid document name')
        path = output / (name + ('.pdf' if document.get('pdf') else '.html'))
        meta = output / (name + '.meta.json'); text_path = output / (name + '.txt')
        if path.exists() and meta.exists():
            receipt = json.loads(meta.read_text()); raw = path.read_bytes()
            if sha256(raw).hexdigest() != receipt['sha256'] or receipt['url'] != document['url']:
                raise ValueError('document archive changed')
        else:
            response = requests.get(document['url'], timeout=(10, 60),
                headers={'User-Agent': 'Mozilla/5.0'})
            response.raise_for_status(); raw = response.content
            if settings.token.encode() in raw:
                raise ValueError('credential echoed')
            if document.get('pdf') and not raw.startswith(b'%PDF'):
                raise ValueError('document is not a PDF')
            path.write_bytes(raw)
            receipt = dict(**document, final_url=response.url,
                sha256=sha256(raw).hexdigest(), downloaded_at=now(), bytes=len(raw), file=path.name)
            atomic_json(meta, receipt)
        if document.get('pdf'):
            if shutil.which('pdftotext'):
                subprocess.run(['pdftotext', '-layout', str(path), str(text_path)], check=True)
            else:
                from pypdf import PdfReader
                text_path.write_text('\n'.join(p.extract_text() for p in PdfReader(path).pages))
        else:
            match = re.search(br'charset=[\"\']?([a-zA-Z0-9_-]+)', raw[:12000], re.I)
            encoding = match[1].decode().lower() if match else 'utf-8'
            if encoding in {'gbk', 'gb2312'}: encoding = 'gb18030'
            decoded = raw.decode(encoding, errors='replace')
            receipt['text_encoding'] = encoding
            receipt['decoding_replacements'] = decoded.count('\ufffd')
            parser = Text(); parser.feed(decoded)
            text_path.write_text('\n'.join(parser.parts))
        receipt['text_sha256'] = sha256(text_path.read_bytes()).hexdigest()
        atomic_json(meta, receipt); documents.append(receipt)
        print('document', name, receipt['bytes'], receipt['sha256'], flush=True)
    client = Client(settings, output); probes = []
    for query in plan.get('requests', []):
        rows, chain = acquire(client, query['endpoint'], query['parameters'])
        value = dict(**query, rows=rows, chain=chain, complete=True)
        atomic_json(output / ('probe-' + query['name'] + '.json'), value)
        probes.append(dict(name=query['name'], rows=len(rows)))
        print('probe', query['name'], len(rows), flush=True)
    atomic_json(output / 'collection.json', dict(plan_sha256=sha256(plan_path.read_bytes()).hexdigest(),
        documents=documents, probes=probes, database_mutations=0, finished_at=now()))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--env', required=True); parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(); collect(args.plan, args.output, Settings.from_env(args.env))


if __name__ == '__main__': main()
