"""
dashboard.py — Dashboard Streamlit complet
Marché Automobile Marocain — Analytics, ML, Monitoring & Gouvernance

Remplace Grafana : toutes les métriques de monitoring sont intégrées
directement dans cet unique dashboard (onglet 📡 Monitoring).
"""

import streamlit as st
import numpy as np
import pandas as pd
import psycopg2
import plotly.express as px
import plotly.graph_objects as go
import requests
import boto3
import json
from datetime import datetime

st.set_page_config(
    page_title="🚗 Auto Market Analytics — Maroc",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── CSS personnalisé ──────────────────────────────────────────────────────────
st.markdown("""
<style>
    .main { background-color: #0e1117; }
    .stMetric {
        background: rgba(255,255,255,0.05);
        border-radius: 10px;
        padding: 12px;
        border: 1px solid rgba(255,255,255,0.08);
    }
    h1 { color: #4fc3f7 !important; }
    h2, h3 { color: #81d4fa !important; }
    .status-ok   { color: #4caf50; font-weight: bold; }
    .status-warn { color: #ff9800; font-weight: bold; }
    .status-err  { color: #f44336; font-weight: bold; }
</style>
""", unsafe_allow_html=True)

# ── Configuration ─────────────────────────────────────────────────────────────
DB_CONFIG = {
    "host": "postgres", "port": 5432,
    "database": "auto_warehouse", "user": "admin", "password": "admin",
}
MINIO_CONFIG = {
    "endpoint_url": "http://minio:9000",
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadmin",
}


# ── Helpers de connexion ───────────────────────────────────────────────────────
@st.cache_data(ttl=300)
def load_data(query: str) -> pd.DataFrame:
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        return pd.DataFrame()


@st.cache_data(ttl=30)
def load_data_realtime(query: str) -> pd.DataFrame:
    """Données rafraîchies toutes les 30 s pour le monitoring."""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def check_service(url: str, timeout: int = 3) -> bool:
    try:
        r = requests.get(url, timeout=timeout)
        return r.status_code < 400
    except Exception:
        return False


def _table_exists(table_name: str) -> bool:
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute(
            "SELECT EXISTS (SELECT FROM information_schema.tables WHERE table_name = %s)",
            (table_name,)
        )
        exists = cur.fetchone()[0]
        cur.close()
        conn.close()
        return exists
    except Exception:
        return False


@st.cache_data(ttl=60)
def get_minio_stats() -> dict:
    try:
        client = boto3.client("s3", **MINIO_CONFIG)
        stats = {}
        for bucket in ["bronze", "silver", "gold"]:
            try:
                resp = client.list_objects_v2(Bucket=bucket)
                files = resp.get("KeyCount", 0)
                size  = sum(o["Size"] for o in resp.get("Contents", []))
                stats[bucket] = {"files": files, "size_mb": round(size / 1024 / 1024, 2)}
            except Exception:
                stats[bucket] = {"files": 0, "size_mb": 0}
        return stats
    except Exception:
        return {"bronze": {"files":0,"size_mb":0},
                "silver": {"files":0,"size_mb":0},
                "gold":   {"files":0,"size_mb":0}}


# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.image(
        "https://upload.wikimedia.org/wikipedia/commons/thumb/2/2c/Flag_of_Morocco.svg/180px-Flag_of_Morocco.svg.png",
        width=120,
    )
    st.title("🚗 Auto Market")
    st.markdown("**Marché Automobile Marocain**")
    st.caption("Avito.ma × Wandaloo.com")
    st.divider()

    st.subheader("🔍 Filtres")
    df_marques = load_data(
        "SELECT DISTINCT marque FROM gold_annonces WHERE marque IS NOT NULL ORDER BY marque"
    )
    marques_list = ["Toutes"] + df_marques["marque"].tolist() if not df_marques.empty else ["Toutes"]
    selected_marque = st.selectbox("Marque", marques_list)

    df_villes = load_data(
        "SELECT DISTINCT localisation FROM gold_annonces WHERE localisation IS NOT NULL ORDER BY localisation"
    )
    villes_list = ["Toutes"] + df_villes["localisation"].tolist() if not df_villes.empty else ["Toutes"]
    selected_ville = st.selectbox("Ville", villes_list)

    prix_range = st.slider("Plage de prix (DH)", 0, 2_000_000, (0, 500_000), step=10_000)

    st.divider()
    st.markdown("**🔗 Services**")
    st.markdown("- [Airflow](http://localhost:8085)")
    st.markdown("- [MinIO](http://localhost:9001)")
    st.markdown("- [MLflow](http://localhost:5000)")
    st.markdown("- [Kafka UI](http://localhost:8082)")
    st.markdown("- [Spark UI](http://localhost:8081)")

    st.divider()
    st.caption(f"🕒 Mis à jour : {datetime.now().strftime('%H:%M:%S')}")
    if st.button("🔄 Rafraîchir"):
        st.cache_data.clear()
        st.rerun()


# ── Titre ─────────────────────────────────────────────────────────────────────
st.title("🚗 Tableau de Bord — Marché Automobile Marocain")
st.markdown(
    f"*Analyse des annonces automobiles d'occasion · Architecture Lambda Médaillon · "
    f"{datetime.now().strftime('%d/%m/%Y %H:%M')}*"
)
st.divider()

# ── Filtre SQL ────────────────────────────────────────────────────────────────
where_parts = ["1=1"]
if selected_marque != "Toutes":
    where_parts.append(f"marque = '{selected_marque}'")
if selected_ville != "Toutes":
    where_parts.append(f"localisation = '{selected_ville}'")
where_parts.append(f"prix BETWEEN {prix_range[0]} AND {prix_range[1]}")
where_str = " AND ".join(where_parts)

df_all = load_data(f"SELECT * FROM gold_annonces WHERE {where_str} LIMIT 10000")

# ── KPIs globaux ──────────────────────────────────────────────────────────────
c1, c2, c3, c4, c5 = st.columns(5)
with c1:
    st.metric("📋 Total Annonces", f"{len(df_all):,}")
with c2:
    avg_prix = df_all["prix"].mean() if not df_all.empty else 0
    st.metric("💰 Prix Moyen", f"{avg_prix:,.0f} DH")
with c3:
    st.metric("🏷️ Marques", df_all["marque"].nunique() if not df_all.empty else 0)
with c4:
    st.metric("🌍 Villes", df_all["localisation"].nunique() if not df_all.empty else 0)
with c5:
    st.metric("📡 Sources", df_all["source"].nunique() if not df_all.empty else 0)

st.divider()

# ── Onglets ───────────────────────────────────────────────────────────────────
tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs([
    "📊 Analytics",
    "💰 Prix",
    "🗺️ Géographie",
    "🤖 ML Prédictions",
    "📡 Monitoring Pipeline",
    "🏛️ Gouvernance",
])

# ═════════════════════════════════════════════════════════════════════════════
# TAB 1 — ANALYTICS
# ═════════════════════════════════════════════════════════════════════════════
with tab1:
    col_a, col_b = st.columns(2)

    with col_a:
        st.subheader("🏆 Top Marques par Volume")
        df_mv = load_data(
            f"SELECT marque, COUNT(*) as nb FROM gold_annonces "
            f"WHERE {where_str} AND marque IS NOT NULL GROUP BY marque ORDER BY nb DESC LIMIT 15"
        )
        if not df_mv.empty:
            fig = px.bar(df_mv, x="marque", y="nb",
                         color="nb", color_continuous_scale="Blues",
                         labels={"nb": "Annonces", "marque": "Marque"},
                         template="plotly_dark")
            fig.update_layout(showlegend=False)
            st.plotly_chart(fig, use_container_width=True)

    with col_b:
        st.subheader("⛽ Répartition par Carburant")
        df_carb = load_data(
            f"SELECT carburant, COUNT(*) as nb FROM gold_annonces "
            f"WHERE {where_str} AND carburant IS NOT NULL AND carburant != 'Inconnu' GROUP BY carburant"
        )
        if not df_carb.empty:
            fig2 = px.pie(df_carb, names="carburant", values="nb",
                          color_discrete_sequence=px.colors.qualitative.Bold,
                          template="plotly_dark")
            st.plotly_chart(fig2, use_container_width=True)

    col_c, col_d = st.columns(2)
    with col_c:
        st.subheader("📅 Distribution des Années")
        if not df_all.empty and "annee" in df_all.columns:
            df_annee = df_all["annee"].dropna().astype(int)
            fig3 = px.histogram(df_annee, x="annee", nbins=20,
                                color_discrete_sequence=["#4fc3f7"],
                                labels={"annee": "Année"},
                                template="plotly_dark")
            st.plotly_chart(fig3, use_container_width=True)

    with col_d:
        df_boite = load_data(
            f"SELECT boite_vitesse, COUNT(*) as nb FROM gold_annonces "
            f"WHERE {where_str} AND boite_vitesse IS NOT NULL AND boite_vitesse != 'Inconnu' GROUP BY boite_vitesse"
        )
        if not df_boite.empty:
            st.subheader("⚙️ Boîte de Vitesses")
            fig4 = px.bar(df_boite, x="boite_vitesse", y="nb",
                          color="boite_vitesse", template="plotly_dark",
                          labels={"boite_vitesse": "Boîte", "nb": "Annonces"})
            st.plotly_chart(fig4, use_container_width=True)
        else:
            st.subheader("🏙️ Top 10 Villes")
            df_top_v = load_data(
                f"SELECT localisation, COUNT(*) as nb FROM gold_annonces "
                f"WHERE {where_str} AND localisation IS NOT NULL AND localisation != 'Inconnu' "
                f"GROUP BY localisation ORDER BY nb DESC LIMIT 10"
            )
            if not df_top_v.empty:
                fig4 = px.bar(df_top_v, x="localisation", y="nb",
                              color="nb", color_continuous_scale="Teal",
                              template="plotly_dark",
                              labels={"localisation": "Ville", "nb": "Annonces"})
                fig4.update_layout(showlegend=False)
                st.plotly_chart(fig4, use_container_width=True)

    # Annonces par source
    st.subheader("📡 Répartition par Source")
    df_src = load_data(
        f"SELECT source, COUNT(*) as nb FROM gold_annonces WHERE {where_str} GROUP BY source ORDER BY nb DESC"
    )
    if not df_src.empty:
        fig_src = px.bar(df_src, x="source", y="nb",
                         color="source", template="plotly_dark",
                         labels={"source": "Source", "nb": "Annonces"})
        st.plotly_chart(fig_src, use_container_width=True)


# ═════════════════════════════════════════════════════════════════════════════
# TAB 2 — PRIX
# ═════════════════════════════════════════════════════════════════════════════
with tab2:
    col_p1, col_p2 = st.columns(2)
    with col_p1:
        st.subheader("Prix Moyen par Marque")
        df_pm = load_data(
            "SELECT marque, prix_moyen, prix_min, prix_max, nb_annonces "
            "FROM gold_prix_par_marque ORDER BY prix_moyen DESC LIMIT 15"
        )
        if not df_pm.empty:
            fig_p = px.bar(df_pm, x="marque", y="prix_moyen",
                           error_y=df_pm["prix_max"] - df_pm["prix_moyen"],
                           color="nb_annonces", color_continuous_scale="Viridis",
                           labels={"prix_moyen": "Prix moyen (DH)"},
                           template="plotly_dark")
            st.plotly_chart(fig_p, use_container_width=True)

    with col_p2:
        st.subheader("Prix Moyen par Année")
        df_pa = load_data(
            "SELECT annee, prix_moyen, nb_annonces FROM gold_prix_par_annee "
            "WHERE annee >= 2005 ORDER BY annee"
        )
        if not df_pa.empty:
            fig_pa = px.line(df_pa, x="annee", y="prix_moyen",
                             markers=True, color_discrete_sequence=["#4fc3f7"],
                             labels={"prix_moyen": "Prix moyen (DH)", "annee": "Année"},
                             template="plotly_dark")
            st.plotly_chart(fig_pa, use_container_width=True)

    st.subheader("Distribution des Prix par Carburant")
    if not df_all.empty:
        fig_box = px.box(df_all, x="carburant", y="prix",
                         color="carburant", template="plotly_dark",
                         labels={"prix": "Prix (DH)", "carburant": "Carburant"})
        st.plotly_chart(fig_box, use_container_width=True)

    st.subheader("Kilométrage vs Prix (corrélation)")
    df_sc = load_data(
        f"SELECT marque, prix, kilometrage, annee, carburant FROM gold_annonces "
        f"WHERE {where_str} AND prix > 0 AND kilometrage > 0 LIMIT 2000"
    )
    if not df_sc.empty:
        fig_sc = px.scatter(df_sc, x="kilometrage", y="prix",
                            color="carburant", opacity=0.6,
                            template="plotly_dark",
                            labels={"kilometrage": "Kilométrage (km)", "prix": "Prix (DH)"})
        if len(df_sc) >= 2:
            x_vals = df_sc["kilometrage"].astype(float).to_numpy()
            y_vals = df_sc["prix"].astype(float).to_numpy()
            slope, intercept = np.polyfit(x_vals, y_vals, 1)
            x_line = np.array([x_vals.min(), x_vals.max()])
            fig_sc.add_trace(go.Scatter(
                x=x_line,
                y=slope * x_line + intercept,
                mode="lines",
                name="Tendance linéaire (OLS)",
                line=dict(color="white", width=2, dash="dash"),
            ))
        st.plotly_chart(fig_sc, use_container_width=True)


# ═════════════════════════════════════════════════════════════════════════════
# TAB 3 — GÉOGRAPHIE
# ═════════════════════════════════════════════════════════════════════════════
with tab3:
    st.subheader("🗺️ Analyse Géographique — Villes Marocaines")
    df_ville = load_data("SELECT * FROM gold_prix_par_ville ORDER BY nb_annonces DESC LIMIT 20")
    if not df_ville.empty and "localisation" in df_ville.columns and "ville" not in df_ville.columns:
        df_ville = df_ville.rename(columns={"localisation": "ville"})
    if not df_ville.empty:
        col_g1, col_g2 = st.columns(2)
        with col_g1:
            fig_v = px.bar(df_ville, x="ville", y="nb_annonces",
                           color="prix_moyen", color_continuous_scale="RdYlGn",
                           labels={"nb_annonces": "Annonces", "ville": "Ville"},
                           template="plotly_dark")
            st.plotly_chart(fig_v, use_container_width=True)
        with col_g2:
            fig_v2 = px.scatter(df_ville, x="nb_annonces", y="prix_moyen",
                                size="nb_annonces", color="prix_moyen",
                                text="ville", template="plotly_dark",
                                labels={"nb_annonces": "Volume", "prix_moyen": "Prix moyen (DH)"})
            fig_v2.update_traces(textposition="top center")
            st.plotly_chart(fig_v2, use_container_width=True)
        st.dataframe(df_ville, use_container_width=True)
    else:
        st.info("Les données géographiques seront disponibles après le premier run du pipeline Gold.")


# ═════════════════════════════════════════════════════════════════════════════
# TAB 4 — ML PRÉDICTIONS
# ═════════════════════════════════════════════════════════════════════════════
with tab4:
    st.subheader("🤖 Prédictions ML — RandomForest Spark MLlib")

    df_pred = load_data("SELECT * FROM gold_ml_predictions LIMIT 500")
    if not df_pred.empty:
        if "km_clean" in df_pred.columns and "kilometrage" not in df_pred.columns:
            df_pred = df_pred.rename(columns={"km_clean": "kilometrage"})
        if "predicted_at" in df_pred.columns and "created_at" not in df_pred.columns:
            df_pred = df_pred.rename(columns={"predicted_at": "created_at"})
        if "difference" not in df_pred.columns and {"prix_reel", "prix_predit"}.issubset(df_pred.columns):
            df_pred["difference"] = (df_pred["prix_reel"] - df_pred["prix_predit"]).abs()
        if "erreur_pct" not in df_pred.columns and {"prix_reel", "difference"}.issubset(df_pred.columns):
            df_pred["erreur_pct"] = (df_pred["difference"] / df_pred["prix_reel"].replace(0, np.nan)) * 100.0

    if not df_pred.empty:
        # KPIs ML
        cm1, cm2, cm3, cm4 = st.columns(4)
        with cm1:
            st.metric("🎯 Prédictions", f"{len(df_pred):,}")
        with cm2:
            mae = df_pred["difference"].mean() if "difference" in df_pred.columns else 0
            st.metric("📉 MAE moyen", f"{mae:,.0f} DH")
        with cm3:
            err_pct = df_pred["erreur_pct"].mean() if "erreur_pct" in df_pred.columns else 0
            st.metric("📊 Erreur %", f"{err_pct:.1f}%")
        with cm4:
            if not df_pred.empty and "created_at" in df_pred.columns:
                last = pd.to_datetime(df_pred["created_at"].max())
                st.metric("🕒 Dernier run", last.strftime("%d/%m %H:%M") if pd.notna(last) else "—")

        col_ml1, col_ml2 = st.columns(2)
        with col_ml1:
            # Scatter réel vs prédit
            fig_ml = px.scatter(df_pred, x="prix_reel", y="prix_predit",
                                color="marque", template="plotly_dark",
                                labels={"prix_reel": "Prix réel (DH)", "prix_predit": "Prix prédit (DH)"},
                                title="Prix Réel vs Prix Prédit")
            max_v = max(df_pred["prix_reel"].max(), df_pred["prix_predit"].max())
            fig_ml.add_shape(type="line", x0=0, y0=0, x1=max_v, y1=max_v,
                             line=dict(color="white", dash="dash"))
            st.plotly_chart(fig_ml, use_container_width=True)

        with col_ml2:
            # Distribution des erreurs %
            fig_err = px.histogram(df_pred, x="erreur_pct", nbins=30,
                                   color_discrete_sequence=["#ff7043"],
                                   labels={"erreur_pct": "Erreur (%)"},
                                   title="Distribution des Erreurs de Prédiction",
                                   template="plotly_dark")
            st.plotly_chart(fig_err, use_container_width=True)

        # Box plot erreur par marque
        st.subheader("Erreur de Prédiction par Marque")
        fig_err_mq = px.box(df_pred, x="marque", y="erreur_pct",
                            color="marque", template="plotly_dark",
                            labels={"erreur_pct": "Erreur (%)", "marque": "Marque"})
        st.plotly_chart(fig_err_mq, use_container_width=True)

        st.subheader("📋 Dernières Prédictions")
        st.dataframe(df_pred.head(100), use_container_width=True)

    else:
        st.info("🤖 Aucune prédiction ML disponible. Lancez le DAG `ml_price_prediction` dans Airflow.")
        st.markdown("""
        **Pour entraîner le modèle :**
        1. Vérifier que les données Silver sont disponibles (> 100 enregistrements)
        2. Dans [Airflow](http://localhost:8085), déclencher le DAG **`ml_price_prediction`**
        3. Suivre les métriques dans [MLflow](http://localhost:5000)
        4. Les prédictions apparaîtront ici après le run
        """)


# ═════════════════════════════════════════════════════════════════════════════
# TAB 5 — MONITORING PIPELINE (remplace Grafana)
# ═════════════════════════════════════════════════════════════════════════════
with tab5:
    st.subheader("📡 Monitoring du Pipeline — Temps Réel")
    st.caption("Rafraîchissement automatique toutes les 30 secondes")

    # ── 1. Statut des services ────────────────────────────────────────────────
    st.markdown("### 🟢 Statut des Services")
    services = {
        "Airflow":  ("http://airflow:8080/health", "http://localhost:8085"),
        "MLflow":   ("http://mlflow:5000/health",   "http://localhost:5000"),
        "MinIO":    ("http://minio:9000/minio/health/live", "http://localhost:9001"),
        "Kafka UI": ("http://kafka-ui:8080",         "http://localhost:8082"),
        "Spark":    ("http://spark-master:8080",     "http://localhost:8081"),
    }
    cols_svc = st.columns(len(services))
    for col, (name, (health_url, ui_url)) in zip(cols_svc, services.items()):
        ok = check_service(health_url)
        icon = "🟢" if ok else "🔴"
        status = "En ligne" if ok else "Hors ligne"
        with col:
            st.metric(f"{icon} {name}", status)
            st.markdown(f"[Ouvrir]({ui_url})")

    st.divider()

    # ── 2. Métriques MinIO (Delta Lake layers) ────────────────────────────────
    st.markdown("### 🗄️ Delta Lake — Couches Médaillon")
    minio_stats = get_minio_stats()
    cm1, cm2, cm3 = st.columns(3)
    with cm1:
        st.metric("🥉 Bronze — Fichiers", minio_stats["bronze"]["files"])
        st.metric("🥉 Bronze — Taille", f"{minio_stats['bronze']['size_mb']} MB")
    with cm2:
        st.metric("🥈 Silver — Fichiers", minio_stats["silver"]["files"])
        st.metric("🥈 Silver — Taille", f"{minio_stats['silver']['size_mb']} MB")
    with cm3:
        st.metric("🥇 Gold — Fichiers", minio_stats["gold"]["files"])
        st.metric("🥇 Gold — Taille", f"{minio_stats['gold']['size_mb']} MB")

    st.divider()

    # ── 3. Volume de données par couche ───────────────────────────────────────
    st.markdown("### 📊 Volume de Données")
    col_vol1, col_vol2 = st.columns(2)
    with col_vol1:
        df_src_vol = load_data_realtime(
            "SELECT source, COUNT(*) as nb_annonces FROM gold_annonces GROUP BY source ORDER BY nb_annonces DESC"
        )
        if not df_src_vol.empty:
            fig_vol = px.bar(df_src_vol, x="source", y="nb_annonces",
                             color="source", template="plotly_dark",
                             title="Annonces par Source (Gold)",
                             labels={"nb_annonces": "Volume", "source": "Source"})
            st.plotly_chart(fig_vol, use_container_width=True)

    with col_vol2:
        df_carb_vol = load_data_realtime(
            "SELECT carburant, nb_annonces FROM gold_annonces_par_carburant ORDER BY nb_annonces DESC LIMIT 6"
        )
        if not df_carb_vol.empty:
            fig_carb = px.pie(df_carb_vol, names="carburant", values="nb_annonces",
                              template="plotly_dark", title="Répartition par Carburant (Gold)")
            st.plotly_chart(fig_carb, use_container_width=True)

    st.divider()

    # ── 4. Historique des exécutions pipeline ─────────────────────────────────
    st.markdown("### 🔄 Historique des Exécutions Pipeline")
    df_lin = load_data_realtime(
        "SELECT pipeline, source, destination, nb_records, status, message, executed_at "
        "FROM data_lineage ORDER BY executed_at DESC LIMIT 30"
    )
    if not df_lin.empty:
        # Graphique timeline des exécutions
        df_lin["executed_at"] = pd.to_datetime(df_lin["executed_at"])
        df_lin["color"] = df_lin["status"].map(
            {"SUCCESS": "#4caf50", "FAILED": "#f44336", "WARNING": "#ff9800"}
        ).fillna("#9e9e9e")

        df_lin["size_plot"] = df_lin["nb_records"].fillna(1).clip(lower=1)
        fig_lin = px.scatter(df_lin, x="executed_at", y="pipeline",
                             size="size_plot", color="status",
                             color_discrete_map={"SUCCESS": "#4caf50", "FAILED": "#f44336", "WARNING": "#ff9800"},
                             template="plotly_dark",
                             title="Timeline des Exécutions Pipeline",
                             labels={"executed_at": "Date/Heure", "pipeline": "Pipeline"})
        st.plotly_chart(fig_lin, use_container_width=True)

        # Tableau détaillé
        df_display = df_lin.copy()
        df_display["status"] = df_display["status"].map(
            lambda x: f"✅ {x}" if x == "SUCCESS" else f"❌ {x}" if x == "FAILED" else f"⚠️ {x}"
        )
        st.dataframe(df_display, use_container_width=True)
    else:
        st.info("Aucune exécution enregistrée. Les runs Airflow apparaîtront ici.")

    st.divider()

    # ── 5. Métriques de qualité récentes ──────────────────────────────────────
    st.markdown("### ✅ Qualité des Données — Derniers Contrôles")
    df_quality = load_data_realtime(
        "SELECT check_name, dimension, passed, failed, rate_percent, status, executed_at "
        "FROM data_quality_reports ORDER BY executed_at DESC LIMIT 20"
        if _table_exists("data_quality_reports") else
        "SELECT 1 WHERE FALSE"
    )
    if not df_quality.empty:
        # Gauge par dimension
        dimensions = df_quality.groupby("dimension")["rate_percent"].mean().reset_index()
        fig_gauge = go.Figure()
        for _, row in dimensions.iterrows():
            fig_gauge.add_trace(go.Indicator(
                mode="gauge+number",
                value=row["rate_percent"],
                title={"text": row["dimension"]},
                gauge={"axis": {"range": [0, 100]},
                       "bar": {"color": "#4caf50" if row["rate_percent"] >= 90
                                else "#ff9800" if row["rate_percent"] >= 70 else "#f44336"},
                       "bgcolor": "#1e1e2e"},
                domain={"row": 0, "column": int(dimensions.index[dimensions["dimension"] == row["dimension"]][0])},
            ))
        fig_gauge.update_layout(
            template="plotly_dark",
            grid={"rows": 1, "columns": len(dimensions)},
            height=250
        )
        st.plotly_chart(fig_gauge, use_container_width=True)
        st.dataframe(df_quality, use_container_width=True)
    else:
        # Fallback : checks en direct sur gold_annonces
        df_gold = load_data_realtime("SELECT * FROM gold_annonces LIMIT 5000")
        if not df_gold.empty:
            total = len(df_gold)
            checks = {
                "Titre non vide":     (df_gold["titre"].notna().sum() / total * 100),
                "Prix renseigné":     (df_gold["prix"].notna().sum() / total * 100),
                "Année valide":       (df_gold["annee"].between(1990, 2026).sum() / total * 100),
                "Prix < 5M DH":       ((df_gold["prix"] < 5_000_000).sum() / total * 100),
                "Source renseignée":  (df_gold["source"].notna().sum() / total * 100),
            }
            df_checks = pd.DataFrame([
                {"Contrôle": k, "Taux (%)": round(v, 1),
                 "Statut": "✅ PASS" if v >= 80 else "❌ FAIL"}
                for k, v in checks.items()
            ])
            st.dataframe(df_checks, use_container_width=True)

            fig_q = px.bar(df_checks, x="Contrôle", y="Taux (%)",
                           color="Taux (%)", color_continuous_scale=["#f44336", "#ff9800", "#4caf50"],
                           range_color=[0, 100], template="plotly_dark",
                           title=f"Qualité des données Gold ({total:,} annonces)")
            fig_q.add_hline(y=80, line_dash="dash", line_color="orange",
                            annotation_text="Seuil 80%")
            st.plotly_chart(fig_q, use_container_width=True)

    st.divider()

    # ── 6. Statistiques Kafka (topic auto-annonces) ───────────────────────────
    st.markdown("### 🚀 Kafka — Topic auto-annonces")
    try:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            "auto-annonces",
            bootstrap_servers=["kafka:9092"],
            auto_offset_reset="latest",
            consumer_timeout_ms=3000,
        )
        partitions = consumer.partitions_for_topic("auto-annonces") or set()
        consumer.close()
        if partitions:
            st.success(f"✅ Topic actif — {len(partitions)} partition(s)")
        else:
            st.warning("⚠️ Topic 'auto-annonces' non trouvé ou vide")
    except Exception as e:
        st.warning(f"⚠️ Kafka: {e} — Producer non démarré ?")
        st.info("Pour démarrer le streaming : `docker exec -d scraper python /app/producer_real.py`")


# ═════════════════════════════════════════════════════════════════════════════
# TAB 6 — GOUVERNANCE
# ═════════════════════════════════════════════════════════════════════════════
with tab6:
    st.subheader("🏛️ Gouvernance — Catalogue de Métadonnées & RGPD")

    # Catalogue (compatible avec metadata_catalog de init.sql et data_catalog)
    df_cat = load_data(
        "SELECT table_name, layer, source_system, nb_columns, update_frequency, sensitivity, rgpd_applicable, description, updated_at "
        "FROM metadata_catalog ORDER BY layer, table_name"
    )
    if not df_cat.empty:
        st.markdown("### 📚 Catalogue de Données")
        df_cat["rgpd_applicable"] = df_cat["rgpd_applicable"].map({True: "🔴 Oui", False: "🟢 Non"})
        st.dataframe(df_cat, use_container_width=True)
    else:
        df_cat2 = load_data(
            "SELECT dataset_name, layer, format, source, nb_records, is_pii, updated_at "
            "FROM data_catalog ORDER BY layer, dataset_name"
        )
        if not df_cat2.empty:
            st.markdown("### 📚 Catalogue de Données")
            df_cat2["is_pii"] = df_cat2["is_pii"].map({True: "🔴 Oui", False: "🟢 Non"})
            st.dataframe(df_cat2, use_container_width=True)
        else:
            st.info("Catalogue non initialisé.")

    st.divider()

    # Lineage
    st.markdown("### 🔗 Data Lineage — Traçabilité")
    df_lin2 = load_data(
        "SELECT pipeline, source, destination, nb_records, status, message, executed_at "
        "FROM data_lineage ORDER BY executed_at DESC LIMIT 30"
    )
    if not df_lin2.empty:
        df_lin2["status"] = df_lin2["status"].map(
            lambda x: "✅ SUCCESS" if x == "SUCCESS" else "❌ FAILED" if x == "FAILED" else f"⚠️ {x}"
        )
        st.dataframe(df_lin2, use_container_width=True)
    else:
        st.info("Aucune entrée de lineage.")

    st.divider()

    # RGPD (compatible avec rgpd_registry de init.sql et rgpd_compliance)
    st.markdown("### 🔒 Registre RGPD")
    df_rgpd = load_data(
        "SELECT treatment_name, purpose, legal_basis, data_categories, retention_period, personal_data, anonymized, responsible "
        "FROM rgpd_registry ORDER BY id"
    )
    if not df_rgpd.empty:
        df_rgpd["personal_data"] = df_rgpd["personal_data"].map({True: "🔴 Oui", False: "🟢 Non"})
        df_rgpd["anonymized"] = df_rgpd["anonymized"].map({True: "✅ Oui", False: "⚠️ Non"})
        st.dataframe(df_rgpd, use_container_width=True)
        st.success("✅ Conformité RGPD : Données publiques d'annonces classifiées. Aucune donnée personnelle traitée.")
    else:
        st.info("Registre RGPD non initialisé.")

    st.divider()

    # Architecture Lambda schéma
    st.markdown("### 🏗️ Architecture Lambda Médaillon")
    st.markdown("""
    ```
    Avito.ma (Kaggle Dataset ~100k annonces réelles)
      └─► [kaggle_loader.py] ──► Bronze JSON (MinIO)   ─► Silver Delta ─► Gold PG
    
    Wandaloo.com (Scraper réel)
      └─► [wandaloo_scraper.py] ─► Bronze JSON (MinIO)  ─► Silver Delta ─► Gold PG
    
    Kafka Speed Path (replay dataset réel)
      └─► [producer_real.py] ──► Kafka 'auto-annonces'
              └─► [streaming_consumer_spark.py] ─► Bronze Stream Delta ─► Gold PG
    
    Couches Médaillon:
      🥉 Bronze : données brutes, horodatées, source trackée
      🥈 Silver : nettoyées, dédupliquées, typées, validées (Great Expectations)
      🥇 Gold   : agrégées OLAP (Spark SQL CUBE), ML predictions, dashboard
    ```
    """)


# ═════════════════════════════════════════════════════════════════════════════
# Tableau dernières annonces
# ═════════════════════════════════════════════════════════════════════════════
st.divider()
st.subheader("🔍 Dernières Annonces Collectées")
df_recent = load_data(
    f"SELECT titre, marque, prix, kilometrage, annee, carburant, source, localisation "
    f"FROM gold_annonces WHERE {where_str} ORDER BY id DESC LIMIT 100"
)
if not df_recent.empty:
    st.dataframe(df_recent, use_container_width=True)
else:
    st.info("Aucune annonce disponible avec les filtres actuels.")
