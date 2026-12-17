"""Read-only local viewer for real Spark/Kafka execution evidence."""
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs, quote
import html, json, mimetypes
ROOT = Path('/opt/pedali') if Path('/opt/pedali').exists() else Path(__file__).resolve().parents[1]

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        query = parse_qs(urlparse(self.path).query)
        if self.path.startswith('/asset/'):
            path = (ROOT / self.path[len('/asset/'):]).resolve()
            if ROOT.resolve() not in path.parents or not path.is_file():
                self.send_error(404); return
            self.send_response(200); self.send_header('Content-Type', mimetypes.guess_type(path.name)[0] or 'application/octet-stream'); self.end_headers(); self.wfile.write(path.read_bytes()); return
        selected=query.get('file',[''])[0]
        files=sorted(p for p in (ROOT/'evidence').rglob('*') if p.is_file() and p.suffix in ('.txt','.log','.json','.csv','.md') and 'eventlogs' not in p.parts)
        links=''.join(f'<a href="/?file={quote(str(p.relative_to(ROOT)))}">{html.escape(p.name)}</a>' for p in files)
        path=(ROOT/selected).resolve()
        content='Select an execution log on the left. Files shown here are read directly from the mounted project.'
        if selected and ROOT.resolve() in path.parents and path.is_file():
            content=path.read_text(encoding='utf-8',errors='replace')
            if path.suffix=='.json':
                try: content=json.dumps(json.loads(content),indent=2,ensure_ascii=False)
                except ValueError: pass
        doc='''<!doctype html><html><head><meta charset="utf-8"><title>Pedali | Preuves d'exécution</title><style>
body{margin:0;font:15px Arial;background:#f6f8fb;color:#15273e}header{background:#132840;color:white;padding:20px 28px}h1{font-size:23px;margin:0 0 6px}small{color:#aec8df}aside{position:fixed;width:245px;padding:18px;height:80vh;overflow:auto}aside a{display:block;color:#175b85;padding:7px 0;font-size:13px;word-break:break-all}main{margin-left:285px;padding:20px 24px}h2{font-size:19px}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:white;padding:20px;border:1px solid #d3dde7;border-radius:5px;font:13px/1.45 Consolas,monospace}p{color:#52697c}a{color:#2676a5}</style></head><body><header><h1>Pedali.ma - Preuves d'exécution réelles</h1><small>Docker local · Spark 3.5.0 · Kafka · GraphFrames · GraphX</small></header><aside>LINKS</aside><main><h2>SELECTED</h2><p>Contenu brut enregistré par les traitements sur cet ordinateur. Actualisez après une nouvelle exécution.</p><pre>CONTENT</pre><p><a href="http://localhost:8080">Spark Master</a> · <a href="http://localhost:18080">Spark History / DAG</a> · <a href="/asset/evidence/network_marrakech.png">Réseau de Marrakech</a></p></main></body></html>'''
        doc=doc.replace('network_marrakech.png','network_casablanca.png').replace('Réseau de Marrakech','Réseau de Casablanca')
        doc=doc.replace('LINKS',links).replace('SELECTED',html.escape(selected or 'Journal des preuves')).replace('CONTENT',html.escape(content))
        self.send_response(200);self.send_header('Content-Type','text/html; charset=utf-8');self.end_headers();self.wfile.write(doc.encode())

if __name__=='__main__': HTTPServer(('0.0.0.0',8765),Handler).serve_forever()
