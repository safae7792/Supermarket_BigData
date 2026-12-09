
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pathlib import Path

# =====================================================
# CONFIGURATION
# =====================================================

st.set_page_config(
    page_title="Supermarket Analytics",
    page_icon="🛒",
    layout="wide"
)

DATA = Path(__file__).parent / "data"

st.markdown("""
<style>
.stApp {
    background-color: #f4f7fb;
}
[data-testid="stSidebar"] {
    background-color: #10253f;
}
[data-testid="stSidebar"] * {
    color: white;
}
[data-testid="stSidebar"] input {
    color: #10253f;
}
[data-testid="stMetric"] {
    background-color: white;
    padding: 20px;
    border-radius: 12px;
    border: 1px solid #dce4ee;
    box-shadow: 0 3px 8px #00000008;
}
h1, h2, h3 {
    color: #10253f;
}

[data-testid="stMetricValue"] {
    font-size: clamp(14px, 1.5vw, 22px) !important;
}

[data-testid="stMetricValue"] * {
    white-space: normal !important;
    overflow-wrap: anywhere !important;
}

[data-testid="stSidebar"] button {
    background-color: #2563eb !important;
    color: white !important;
    border: 1px solid #2563eb !important;
}

[data-testid="stSidebar"] button * {
    color: white !important;
}

[data-testid="stSidebar"] input {
    color: #10253f !important;
}

[data-testid="stSidebar"] [data-baseweb="select"] * {
    color: #10253f !important;
}

</style>
""", unsafe_allow_html=True)

# =====================================================
# CHARGEMENT DES DONNEES
# =====================================================

@st.cache_data
def load_data(name, modified):
    return pd.read_csv(DATA / f"{name}.csv")


def read(name):
    path = DATA / f"{name}.csv"
    return load_data(name, path.stat().st_mtime)


if st.sidebar.button("Actualiser les donnees"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.caption("Environnement de test CDC")

ventes = read("ventes_dashboard").copy()

ventes["date_vente"] = pd.to_datetime(
    ventes["date_vente"]
)

ventes["annee"] = ventes["date_vente"].dt.year

# =====================================================
# MENU PRINCIPAL
# =====================================================

st.sidebar.title("🛒 Supermarket")
st.sidebar.caption("Big Data & Intelligence décisionnelle")

page = st.sidebar.radio(
    "Navigation",
    [
        "Vue globale",
        "Analyse des ventes",
        "Produits et magasins",
        "Machine Learning",
        "Gestion des stocks"
    ]
)

st.sidebar.divider()

st.sidebar.markdown("**Projet Big Data décisionnel**")
st.sidebar.write("Safae Assal")
st.sidebar.write("Imane Mtal")
st.sidebar.caption("EMSI — 5AIDM")

# =====================================================
# FILTRES INTERACTIFS
# =====================================================

df = ventes.copy()

if page in [
    "Vue globale",
    "Analyse des ventes",
    "Produits et magasins"
]:

    st.sidebar.subheader("Filtres")

    annees = sorted(
        ventes["annee"].unique().tolist()
    )

    annee = st.sidebar.selectbox(
        "Année",
        ["Toutes"] + annees
    )

    magasins = st.sidebar.multiselect(
        "Magasins",
        sorted(ventes["magasin_id"].unique())
    )

    categories = st.sidebar.multiselect(
        "Catégories",
        sorted(ventes["categorie"].unique())
    )

    periode = st.sidebar.date_input(
        "Période",
        value=(
            ventes["date_vente"].min().date(),
            ventes["date_vente"].max().date()
        )
    )

    if annee != "Toutes":
        df = df[df["annee"] == annee]

    if magasins:
        df = df[df["magasin_id"].isin(magasins)]

    if categories:
        df = df[df["categorie"].isin(categories)]

    if len(periode) == 2:
        df = df[
            df["date_vente"].between(
                pd.Timestamp(periode[0]),
                pd.Timestamp(periode[1])
            )
        ]

    if df.empty:
        st.warning("Aucune donnée pour ces filtres.")
        st.stop()


def money(value):
    return f"{value:,.2f} DH".replace(",", " ")


def number(value):
    return f"{value:,.0f}".replace(",", " ")


# =====================================================
# PAGE 1 : VUE GLOBALE
# =====================================================

if page == "Vue globale":

    st.title("🛒 Supermarket Analytics")
    st.caption(
        "Pilotage intelligent des performances commerciales"
    )

    ca = df["chiffre_affaires"].sum()
    transactions = df["nombre_transactions"].sum()
    quantite = df["quantite_vendue"].sum()

    moyenne = ca / transactions if transactions else 0

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Chiffre d'affaires", money(ca))
    c2.metric("Transactions", number(transactions))
    c3.metric("Quantité vendue", number(quantite))
    c4.metric("Montant moyen", money(moyenne))

    st.divider()

    mensuel = df.assign(
        mois=df["date_vente"].dt.to_period("M").astype(str)
    ).groupby("mois", as_index=False)[
        "chiffre_affaires"
    ].sum()

    mensuel["annee"] = mensuel["mois"].str[:4]

    fig = px.line(
        mensuel,
        color="annee",
        x="mois",
        y="chiffre_affaires",
        markers=True,
        title="Évolution mensuelle du chiffre d'affaires",
        labels={
            "mois": "Mois",
            "chiffre_affaires": "CA (DH)"
        }
    )

    fig.update_traces(
        line=dict(color="#2563eb", width=3)
    )

    st.plotly_chart(fig, use_container_width=True)

    c1, c2 = st.columns(2)

    cat = df.groupby(
        "categorie", as_index=False
    )["chiffre_affaires"].sum()

    c1.plotly_chart(
        px.bar(
            cat.sort_values("chiffre_affaires"),
            x="chiffre_affaires",
            y="categorie",
            orientation="h",
            title="Performance des catégories",
            color="chiffre_affaires",
            color_continuous_scale="Blues"
        ),
        use_container_width=True
    )

    paiement = df.groupby(
        "mode_paiement", as_index=False
    )["nombre_transactions"].sum()

    c2.plotly_chart(
        px.pie(
            paiement,
            names="mode_paiement",
            values="nombre_transactions",
            hole=0.5,
            title="Modes de paiement"
        ),
        use_container_width=True
    )

    st.info(
        "Les données historiques couvrent 2025. "
        "Les événements CDC de décembre 2026 sont "
        "des données de démonstration."
    )

# =====================================================
# PAGE 2 : ANALYSE DES VENTES
# =====================================================

elif page == "Analyse des ventes":

    st.title("📈 Analyse des ventes")

    daily = df.groupby(
        "date_vente", as_index=False
    ).agg({
        "chiffre_affaires": "sum",
        "quantite_vendue": "sum",
        "nombre_transactions": "sum"
    })

    daily["annee"] = daily["date_vente"].dt.year.astype(str)

    indicateur = st.selectbox(
        "Indicateur à analyser",
        [
            "chiffre_affaires",
            "quantite_vendue",
            "nombre_transactions"
        ]
    )

    st.plotly_chart(
        px.line(
            daily,
            color="annee",
            x="date_vente",
            y=indicateur,
            title="Évolution journalière",
            markers=True
        ),
        use_container_width=True
    )

    st.subheader("Analyse des sources")

    sources = df.groupby(
        "source", as_index=False
    ).agg({
        "chiffre_affaires": "sum",
        "nombre_transactions": "sum"
    })

    st.dataframe(
        sources,
        use_container_width=True,
        hide_index=True
    )

    st.subheader("Heures de forte activité — Global")

    st.caption(
        "Cette analyse horaire globale est indépendante "
        "des filtres latéraux."
    )

    heures = read("analyse_heures")

    st.plotly_chart(
        px.bar(
            heures.sort_values("heure"),
            x="heure",
            y="nombre_transactions",
            color="nombre_transactions",
            color_continuous_scale="Blues",
            title="Transactions par heure"
        ),
        use_container_width=True
    )

# =====================================================
# PAGE 3 : PRODUITS ET MAGASINS
# =====================================================

elif page == "Produits et magasins":

    st.title("🏪 Performance commerciale")

    produits = df.groupby(
        ["produit", "categorie"],
        as_index=False
    ).agg({
        "chiffre_affaires": "sum",
        "quantite_vendue": "sum",
        "nombre_transactions": "sum"
    })

    top = produits.nlargest(
        5, "chiffre_affaires"
    )

    st.plotly_chart(
        px.bar(
            top,
            x="produit",
            y="chiffre_affaires",
            color="produit",
            title="Top 5 produits par chiffre d'affaires"
        ),
        use_container_width=True
    )

    magasins_df = df.groupby(
        "magasin_id", as_index=False
    ).agg({
        "chiffre_affaires": "sum",
        "quantite_vendue": "sum",
        "nombre_transactions": "sum"
    })

    st.plotly_chart(
        px.bar(
            magasins_df,
            x="magasin_id",
            y="chiffre_affaires",
            color="magasin_id",
            title="Comparaison des magasins"
        ),
        use_container_width=True
    )

    st.subheader("Détails des produits")

    st.dataframe(
        produits.sort_values(
            "chiffre_affaires",
            ascending=False
        ),
        use_container_width=True,
        hide_index=True
    )

# =====================================================
# PAGE 4 : MACHINE LEARNING
# =====================================================

elif page == "Machine Learning":

    st.title("🤖 Intelligence artificielle")

    comparaison = read(
        "ml_model_comparison"
    ).sort_values("rmse")

    best = comparaison.iloc[0]

    baseline = comparaison[
        comparaison["model"] == "baseline_7j"
    ].iloc[0]

    gain = (
        (baseline["rmse"] - best["rmse"])
        / baseline["rmse"]
    ) * 100

    c1, c2, c3 = st.columns(3)

    c1.metric("Meilleure méthode", best["model"])
    c2.metric("RMSE validation", f"{best['rmse']:.4f}")
    c3.metric("Réduction RMSE", f"{gain:.2f} %")

    st.plotly_chart(
        px.bar(
            comparaison,
            x="model",
            y="rmse",
            color="model",
            title="Comparaison des modèles ML — Validation"
        ),
        use_container_width=True
    )

    st.dataframe(
        comparaison.round(4),
        use_container_width=True,
        hide_index=True
    )

    st.subheader("Quantités réelles et prédites — Test")

    pred = read("ml_predictions_test").copy()

    pred["date_vente"] = pd.to_datetime(
        pred["date_vente"]
    )

    produit = st.selectbox(
        "Produit",
        sorted(pred["produit_id"].unique())
    )

    magasin = st.selectbox(
        "Magasin",
        sorted(pred["magasin_id"].unique())
    )

    selected = pred[
        (pred["produit_id"] == produit)
        & (pred["magasin_id"] == magasin)
    ].sort_values("date_vente")

    fig = go.Figure()

    fig.add_trace(go.Scatter(
        x=selected["date_vente"],
        y=selected["quantite_reelle"],
        name="Quantité réelle",
        mode="lines+markers"
    ))

    fig.add_trace(go.Scatter(
        x=selected["date_vente"],
        y=selected["quantite_predite"],
        name="Quantité prédite",
        mode="lines+markers"
    ))

    st.plotly_chart(
        fig,
        use_container_width=True
    )

    st.caption(
        "Évaluation à un jour sur les données "
        "historiques synthétiques de 2025."
    )

    st.dataframe(
        selected.round(2),
        use_container_width=True,
        hide_index=True
    )

# =====================================================
# PAGE 5 : GESTION DES STOCKS
# =====================================================

elif page == "Gestion des stocks":

    st.title("📦 Prédictions et gestion des stocks")

    stocks = read("predictions_ventes").copy()

    st.write(
        "Date de prédiction :",
        stocks["date_vente"].max()
    )

    magasin = st.selectbox(
        "Magasin",
        ["Tous"] + sorted(
            stocks["magasin_id"].unique()
        )
    )

    if magasin != "Tous":
        stocks = stocks[
            stocks["magasin_id"] == magasin
        ].copy()

    marge = st.slider(
        "Marge de sécurité (%)",
        min_value=0,
        max_value=40,
        value=15
    )

    import numpy as np

    stocks["stock_securite"] = np.ceil(
        stocks["quantite_predite"] * marge / 100
    ).astype(int)

    stocks["stock_recommande"] = (
        stocks["quantite_predite"]
        + stocks["stock_securite"]
    )

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Ventes prévues",
        number(stocks["quantite_predite"].sum())
    )

    c2.metric(
        "Stock de sécurité",
        number(stocks["stock_securite"].sum())
    )

    c3.metric(
        "Stock recommandé",
        number(stocks["stock_recommande"].sum())
    )

    synthese = stocks.groupby(
        "magasin_id", as_index=False
    )[[
        "quantite_predite",
        "stock_securite",
        "stock_recommande"
    ]].sum()

    st.plotly_chart(
        px.bar(
            synthese,
            x="magasin_id",
            y=["quantite_predite", "stock_recommande"],
            barmode="group",
            title="Ventes prévues et stock recommandé"
        ),
        use_container_width=True
    )

    st.subheader("Recommandations par produit")

    st.dataframe(
        stocks.sort_values(
            "stock_recommande",
            ascending=False
        ),
        use_container_width=True,
        hide_index=True
    )

    st.download_button(
        "Télécharger les recommandations",
        stocks.to_csv(index=False).encode("utf-8-sig"),
        file_name="recommandations_stocks.csv",
        mime="text/csv"
    )

    st.info(
        "Recommandations indicatives : la marge de "
        "sécurité est une hypothèse ajustable. "
        "Les stocks réels et les délais fournisseurs "
        "ne sont pas disponibles."
    )

# =====================================================
# PIED DE PAGE
# =====================================================

st.divider()

st.caption(
    "Supermarket Big Data | Safae Assal & Imane Mtal "
    "| EMSI | Spark • Delta Lake • MLlib • MLflow"
)
