"""Tableau de bord d'exploitation Pedali.

Couche de restitution : lit les résultats Gold (Delta et Parquet) et Silver écrits par Spark.
Elle ne recalcule pas les traitements et n'occupe aucun cœur du cluster.
"""
import json
from pathlib import Path
import altair as alt
import pandas as pd
import pyarrow.compute as pc
import pyarrow.dataset as ds
import streamlit as st
from deltalake import DeltaTable

ROOT = Path("/opt/pedali")
LAKE = ROOT / "lake"
VILLES = ["Casablanca", "Marrakech", "Rabat", "Tanger"]
COULEURS = alt.Scale(domain=VILLES, range=["#0B7A75", "#D1495B", "#30638E", "#E0A030"])
st.set_page_config(page_title="Pedali | Exploitation", page_icon="🚲", layout="wide")


def fichiers_valides(dossier):
    """Fichiers validés par Spark : le journal _spark_metadata ignore ceux d'un micro-batch interrompu."""
    journal = dossier / "_spark_metadata"
    if not journal.exists():
        return []
    lots = {}
    for f in journal.iterdir():
        nom = f.name.removesuffix(".compact")
        if nom.isdigit():
            lots[int(nom)] = f
    compacts = [n for n, f in lots.items() if f.name.endswith(".compact")]
    debut = max(compacts, default=0)
    noms = set()
    for n, f in lots.items():
        if n >= debut:
            for ligne in f.read_text(encoding="utf-8").splitlines()[1:]:
                noms.add(json.loads(ligne)["path"].split(str(dossier.relative_to(ROOT)) + "/", 1)[1])
    return [str(dossier / n) for n in sorted(noms) if (dossier / n).exists()]


def avec_debut(table):
    """Extrait le début de la fenêtre Spark (structure start/end) dans une colonne simple."""
    if "window" not in table.column_names:
        return table.to_pandas()
    debut = pc.struct_field(table["window"], "start")
    return table.drop_columns(["window"]).append_column("debut", debut).to_pandas()


@st.cache_data(ttl=5, show_spinner=False)
def flux(nom, colonnes=None):
    f = fichiers_valides(LAKE / nom)
    if not f:
        return pd.DataFrame()
    d = ds.dataset(f, format="parquet", partitioning="hive", partition_base_dir=str(LAKE / nom))
    return avec_debut(d.to_table(columns=colonnes))


@st.cache_data(ttl=5, show_spinner=False)
def kpi_delta():
    chemin = LAKE / "gold/kpi_city_10min"
    if not (chemin / "_delta_log").exists():
        return pd.DataFrame(), None
    t = DeltaTable(str(chemin))
    return avec_debut(t.to_pyarrow_table()), t.version()


@st.cache_data(ttl=60, show_spinner=False)
def graphe(nom):
    d = LAKE / "gold" / nom
    return ds.dataset(str(d), format="parquet", partitioning="hive").to_table().to_pandas() if d.exists() else pd.DataFrame()


def n(x, d=0):
    return f"{x:,.{d}f}".replace(",", " ").replace(".", ",")


def vide(commande):
    st.info(f"Pas encore de données. Lancez : `.\\run_project.ps1 -Step {commande}`")
    st.stop()


page = st.sidebar.radio("Pedali.ma", ["Exploitation", "Flux en direct", "Réseau et rééquilibrage"])
villes = st.sidebar.multiselect("Villes", VILLES, VILLES) or VILLES
st.sidebar.caption("Données synthétiques. L'heure affichée est celle des événements simulés (UTC).")


def exploitation():
    st.title("Exploitation")
    s = flux("silver/trips_clean", ["status", "city", "vehicle_type", "vehicle_id", "start_station", "zone_type", "duration_s", "price_mad", "event_time"])
    if s.empty:
        vide("stream")
    types = st.sidebar.multiselect("Types de véhicule", ["BIKE", "EBIKE", "SCOOTER"], ["BIKE", "EBIKE", "SCOOTER"]) or ["BIKE", "EBIKE", "SCOOTER"]
    s = s[s.city.isin(villes) & s.vehicle_type.isin(types)]
    if s.empty:
        st.warning("Aucun événement pour ces filtres.")
        return
    fin = s[s.status == "ENDED"]
    c = st.columns(5)
    c[0].metric("Trajets terminés", n(len(fin)))
    c[1].metric("Chiffre d'affaires (MAD)", n(fin.price_mad.sum()))
    c[2].metric("Durée moyenne", n(fin.duration_s.mean() / 60, 1) + " min" if len(fin) else "–")
    c[3].metric("Taux de pannes", n(100 * (s.status == "FAULT_REPORTED").mean(), 1) + " %")
    c[4].metric("Taux d'annulation", n(100 * (s.status == "CANCELLED").mean(), 1) + " %")

    k, _ = kpi_delta()
    t = flux("gold/rates_sliding")
    g, d = st.columns(2)
    with g:
        st.subheader("Chiffre d'affaires par 10 min")
        if len(k):
            x = k[k.city.isin(villes)].sort_values("debut")
            x = x[x.debut >= x.debut.max() - pd.Timedelta(hours=3)]
            st.altair_chart(alt.Chart(x).mark_line(point=True).encode(
                x=alt.X("debut:T", title="Début de fenêtre", axis=alt.Axis(format="%H:%M")), y=alt.Y("revenue:Q", title="MAD"),
                color=alt.Color("city:N", title=None, scale=COULEURS, legend=alt.Legend(orient="bottom")),
                tooltip=["city", "trips", "revenue", "avg_duration"]), use_container_width=True)
            st.caption("Table Delta Gold, tous types de véhicule, 3 dernières heures simulées.")
    with d:
        st.subheader("Pannes par fenêtre glissante")
        if len(t):
            x = t[t.city.isin(villes)]
            x = x[x.debut >= x.debut.max() - pd.Timedelta(hours=3)]
            st.altair_chart(alt.Chart(x).mark_line(point=True).encode(
                x=alt.X("debut:T", title="Début de fenêtre", axis=alt.Axis(format="%H:%M")),
                y=alt.Y("fault_rate:Q", title="Part des événements", axis=alt.Axis(format="%")),
                color=alt.Color("city:N", title=None, scale=COULEURS, legend=alt.Legend(orient="bottom")),
                tooltip=["city", "events", "faults", alt.Tooltip("fault_rate:Q", format=".1%")]), use_container_width=True)
            st.caption("Fenêtre de 10 min glissant toutes les 5 min, tous types de véhicule.")

    g, d = st.columns(2)
    with g:
        st.subheader("Trajets terminés par type de véhicule")
        x = fin.groupby(["city", "vehicle_type"]).size().reset_index(name="trajets")
        st.altair_chart(alt.Chart(x).mark_bar().encode(
            y=alt.Y("vehicle_type:N", title=None), x=alt.X("trajets:Q", title="Trajets"),
            color=alt.Color("city:N", title=None, scale=COULEURS, legend=alt.Legend(orient="bottom")), tooltip=["city", "vehicle_type", "trajets"]).properties(height=230), use_container_width=True)
    with d:
        st.subheader("Véhicules à contrôler")
        p = s[s.status == "FAULT_REPORTED"].groupby("vehicle_id").size().sort_values(ascending=False).head(5)
        st.dataframe(p.rename("Signalements de panne").rename_axis("Véhicule").reset_index(), hide_index=True, use_container_width=True)
    st.subheader("Stations de départ les plus actives")
    top = (fin.groupby(["start_station", "city", "zone_type"]).agg(Trajets=("price_mad", "size"), CA=("price_mad", "sum"))
           .sort_values("Trajets", ascending=False).head(10).round(0).reset_index()
           .rename(columns={"start_station": "Station", "city": "Ville", "zone_type": "Zone", "CA": "CA (MAD)"}))
    st.dataframe(top, hide_index=True, use_container_width=True)


@st.fragment(run_every="5s")
def direct():
    journal = LAKE / "monitoring/live_progress.jsonl"
    p = pd.DataFrame([json.loads(l) for l in journal.read_text().splitlines() if l.endswith("}")]) if journal.exists() else pd.DataFrame()
    s = flux("silver/trips_clean", ["trip_id", "status"])
    k, version = kpi_delta()
    c = st.columns(4)
    c[0].metric("Événements Silver", n(len(s)))
    c[1].metric("Doublons en Silver", n(s.duplicated().sum()) if len(s) else "–")
    c[2].metric("Fenêtres Gold (Delta)", n(len(k)))
    c[3].metric("Version de la table Delta", version if version is not None else "–")
    if p.empty:
        st.info("Le flux continu n'a pas encore tourné. Lancez : `.\\run_project.ps1 -Step live`")
        return
    p["time"] = pd.to_datetime(p.time)
    dernier = p.time.max()
    retard = (pd.Timestamp.now(tz="UTC") - dernier).total_seconds()
    if retard < 45:
        st.success(f"Flux actif : dernier micro-batch il y a {retard:.0f} s.")
    else:
        st.warning(f"Flux arrêté. Dernier micro-batch : {dernier:%d/%m %H:%M} UTC.")
    v = p[p["query"] == "silver"].drop_duplicates(["run", "batch"]).tail(40)
    if v.empty:
        return
    x = v.iloc[-1]
    c = st.columns(4)
    c[0].metric("Débit du dernier micro-batch", n(x.processed_rps or 0, 0) + " év./s")
    c[1].metric("Durée du micro-batch", n(x.duration_ms / 1000, 1) + " s")
    c[2].metric("Doublons éliminés", n(p[p["query"] == "silver"].duplicates_dropped.sum()))
    c[3].metric("Rejetés par le watermark", n(p[p["query"] == "silver"].late_dropped.sum()))
    g, d = st.columns(2)
    axe = alt.X("batch:O", title="Micro-batch", axis=alt.Axis(labelOverlap=True))
    g.subheader("Événements par micro-batch")
    g.altair_chart(alt.Chart(v).mark_bar(color="#0B7A75").encode(x=axe, y=alt.Y("rows:Q", title="Événements")), use_container_width=True)
    d.subheader("Durée des micro-batches")
    d.altair_chart(alt.Chart(v.assign(s=v.duration_ms / 1000)).mark_line(point=alt.OverlayMarkDef(color="#D1495B"), color="#D1495B").encode(x=axe, y=alt.Y("s:Q", title="Secondes")), use_container_width=True)
    st.caption(f"Requête silver du mode continu, déclenchée toutes les 10 s. Watermark : {x.watermark}. Actualisation toutes les 5 s.")


def reseau():
    st.title("Réseau et rééquilibrage")
    b = graphe("graph_analysis/balance")
    e = graphe("graph_input/edges_period")
    if b.empty or e.empty:
        vide("graphs")
    ville = st.selectbox("Ville", villes)
    noms = {"matin": "Matin (avant 11 h)", "journee": "Journée (11 h à 17 h)", "soir": "Soir (après 17 h)"}
    periode = st.radio("Période", list(noms), format_func=noms.get, horizontal=True)
    b = b.astype({"city": str})
    b = b[(b.city == ville) & (b.period == periode)].copy()
    e = e.astype({"city": str, "period": str})
    e = e[(e.city == ville) & (e.period == periode)].nlargest(30, "weight")
    b["Action"] = b.action.map({"REAPPROVISIONNER": "À réapprovisionner", "DELESTER": "À délester", "SURVEILLER": "Équilibrée"})
    c = st.columns(3)
    c[0].metric("À réapprovisionner", int((b.action == "REAPPROVISIONNER").sum()))
    c[1].metric("À délester", int((b.action == "DELESTER").sum()))
    c[2].metric("Équilibrées", int((b.action == "SURVEILLER").sum()))
    pos = b.set_index("id")[["lat", "lon"]]
    e = e.join(pos, on="src").join(pos, on="dst", rsuffix="2").dropna()
    fx = alt.X("lon:Q", title="Longitude", scale=alt.Scale(zero=False, padding=15))
    fy = alt.Y("lat:Q", title="Latitude", scale=alt.Scale(zero=False, padding=15))
    liens = alt.Chart(e).mark_rule(opacity=.35, color="#30638E").encode(x=fx, y=fy, x2="lon2:Q", y2="lat2:Q",
        strokeWidth=alt.StrokeWidth("weight:Q", scale=alt.Scale(range=[.5, 9]), legend=None), tooltip=["src", "dst", "weight"])
    points = alt.Chart(b).mark_circle(opacity=.9, stroke="white").encode(x=fx, y=fy,
        size=alt.Size("pagerank_normalized:Q", scale=alt.Scale(range=[40, 700]), legend=None),
        color=alt.Color("Action:N", title=None, scale=alt.Scale(domain=["À réapprovisionner", "À délester", "Équilibrée"], range=["#D1495B", "#E0A030", "#9DB4C0"]), legend=alt.Legend(orient="bottom")),
        tooltip=["id", "zone_type", "arrivals", "departures", "net", "capacity"])
    st.altair_chart((liens + points).properties(height=460), use_container_width=True)
    st.caption("Taille : PageRank sur la journée. Traits : 30 liaisons les plus fréquentées. Seuil d'action : solde net ≥ 50 % de la capacité. Positions synthétiques.")
    g, d = st.columns(2)
    with g:
        st.subheader("Stations prioritaires")
        x = b[b.action != "SURVEILLER"].copy()
        x = x.reindex(x.capacity_ratio.abs().sort_values(ascending=False).index).head(10)
        st.dataframe(x[["id", "zone_type", "Action", "arrivals", "departures", "net", "capacity"]].rename(columns={
            "id": "Station", "zone_type": "Zone", "arrivals": "Arrivées", "departures": "Départs", "net": "Solde", "capacity": "Capacité"}), hide_index=True, use_container_width=True)
    with d:
        st.subheader("Transferts proposés")
        r = pd.DataFrame(json.loads((ROOT / "evidence/rebalancing_routes.json").read_text(encoding="utf-8")))
        r = r[(r.city == ville) & (r.period == periode)]
        st.dataframe(r[["from", "to", "vehicles", "distance_estimate_km"]].rename(columns={
            "from": "Depuis", "to": "Vers", "vehicles": "Véhicules", "distance_estimate_km": "Distance (km)"}), hide_index=True, use_container_width=True)


if page == "Exploitation":
    exploitation()
elif page == "Flux en direct":
    st.title("Flux en direct")
    direct()
else:
    reseau()
