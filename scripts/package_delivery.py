from __future__ import annotations

import hashlib
import html
import json
import os
from pathlib import Path
import zipfile

from pypdf import PdfReader

ROOT = Path(__file__).resolve().parents[1]
SCREENSHOTS = ROOT / "screenshots"
PDF = ROOT / "docs" / "Rapport_Pedali_10_pages.pdf"
DELIVERY = ROOT.parent / "livrable zipped" / "Pedali_Mohamed-Chrorou_Aymane-Naouri.zip"

CATEGORIES = {
    "Spark Master et deux Workers": ["01_spark_master.png", "00_active_spark_worker.png", "00_docker_desktop.png"],
    "DAG et stages Spark UI": ["03_rdd_dag_stages.png", "06_sql_dag_stages.png"],
    "explain(True)": ["05_sql_explain_full.png", "05_sql_physical_plan.png"],
    "Micro-batches console": ["07_console_microbatches.png"],
    "Bronze, Silver et Gold": ["18_mc_lake_layers.png", "20_live_lake_layers.png", "02_lake_bucket.png"],
    "Historique Delta Gold": ["09_delta_history.png", "19_gold_kpi.png"],
    "Consumer group Kafka": ["08_kafka_consumer_groups.png", "16_checkpoint_recovery.png"],
    "Tableau de bord": ["21_dashboard_exploitation.png", "22_dashboard_flux.png", "23_dashboard_reseau.png"],
    "GraphFrames, GraphX et Parquet": ["10_graphframes_model_motifs.png", "11_graph_model.png", "12_graph_motifs.png", "13_graphx_summary.png", "14_rebalance_routes.png", "14_rebalance_summary.png", "15_parquet_exports.png", "17_network_casablanca.png", "09_graphx_pagerank_comparison.png"],
}

def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()

def build_gallery(files: list[Path]) -> None:
    cards = []
    for file in files:
        label = file.stem.replace("_", " ").title()
        cards.append(f'<figure><a href="{html.escape(file.name)}"><img src="{html.escape(file.name)}" loading="lazy"></a><figcaption>{html.escape(label)}</figcaption></figure>')
    page = """<!doctype html><html lang="fr"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Preuves Pedali.ma</title><style>body{font:16px Arial,sans-serif;margin:0;background:#edf2f4;color:#153040}header{padding:28px 5vw;background:#12384b;color:white}main{padding:24px 5vw;display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:20px}figure{margin:0;background:white;border-radius:8px;overflow:hidden;box-shadow:0 3px 15px #17384b22}img{width:100%;height:260px;object-fit:contain;background:#f7f8f8}figcaption{padding:12px;font-weight:700}</style><header><h1>Pedali.ma - galerie des preuves</h1><p>28 captures réelles de l'execution locale, classées par nom.</p></header><main>""" + "".join(cards) + "</main></html>"
    (SCREENSHOTS / "index.html").write_text(page, encoding="utf-8")

def wanted(path: Path) -> bool:
    rel = path.relative_to(ROOT)
    if any(part in {"tmp", "other", "__pycache__", ".pytest_cache"} for part in rel.parts):
        return False
    if rel.parts[0] in {".git", ".gitignore", ".gitattributes"}:
        return True  # le dépôt et son historique font partie du rendu
    if path.suffix in {".pyc", ".crc"} or path.name.startswith("."):
        return False
    return rel.as_posix() != "docs/rapport_final.pdf"

def main() -> None:
    screenshots = sorted(SCREENSHOTS.glob("*.png"))
    assert len(screenshots) == 28, f"28 captures attendues, {len(screenshots)} trouvees"
    assert len(PdfReader(str(PDF)).pages) == 10, "Le rapport doit contenir exactement 10 pages"
    expected = {name for names in CATEGORIES.values() for name in names}
    assert expected.issubset({p.name for p in screenshots}), "Une preuve obligatoire manque"
    build_gallery(screenshots)

    manifest = {
        "project": "Pedali.ma - plateforme Big Data",
        "authors": ["CHROROU Mohamed", "NAOURI Aymane"],
        "report_pages": 10,
        "screenshot_count": len(screenshots),
        "categories": CATEGORIES,
        "screenshots": [{"file": p.name, "sha256": sha256(p), "bytes": p.stat().st_size} for p in screenshots],
    }
    (ROOT / "evidence" / "delivery_manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    DELIVERY.parent.mkdir(parents=True, exist_ok=True)
    temporary = DELIVERY.with_suffix(".tmp.zip")
    with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for path in sorted(ROOT.rglob("*")):
            if path.is_file() and wanted(path):
                archive.write(path, Path(ROOT.name) / path.relative_to(ROOT))
        archive.write(PDF, "Rapport_Pedali.pdf")
        archive.write(ROOT / "docs" / "Presentation_Pedali.pptx", "Presentation_Pedali.pptx")
    with zipfile.ZipFile(temporary) as archive:
        assert archive.testzip() is None, "Archive ZIP corrompue"
        names = set(archive.namelist())
        prefix = ROOT.name + "/"
        assert prefix + "docs/Rapport_Pedali_10_pages.pdf" in names
        assert prefix + "screenshots/index.html" in names
        assert sum(name.startswith(prefix + "screenshots/") and name.endswith(".png") for name in names) == 28
    os.replace(temporary, DELIVERY)
    print(json.dumps({"zip": str(DELIVERY), "bytes": DELIVERY.stat().st_size, "screenshots": 28, "pages": 10}, ensure_ascii=False))

if __name__ == "__main__":
    main()
