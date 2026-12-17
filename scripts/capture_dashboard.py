"""Captures du tableau de bord réel (Chromium sans interface). Prérequis : pip install playwright ; playwright install chromium."""
import os
from pathlib import Path
from playwright.sync_api import sync_playwright
S=Path(__file__).resolve().parents[1]/'screenshots'
with sync_playwright() as p:
    b=p.chromium.launch(executable_path=os.environ.get('CHROMIUM') or None);g=b.new_page(viewport={'width':1440,'height':1180},locale='fr-FR')
    g.goto('http://localhost:8502')
    for nom,fichier in [('Exploitation','21_dashboard_exploitation'),('Flux en direct','22_dashboard_flux'),('Réseau et rééquilibrage','23_dashboard_reseau')]:
        g.get_by_text(nom,exact=True).first.click();g.wait_for_timeout(14000)
        g.evaluate("document.querySelector('header')&&(document.querySelector('header').style.visibility='hidden')")
        g.screenshot(path=str(S/(fichier+'.png')))
        print(fichier,'ERREUR' if g.locator('[data-testid=stException]').count() else 'ok')
    b.close()
