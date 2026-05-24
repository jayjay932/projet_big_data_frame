import streamlit as st
import requests
import pandas as pd
import plotly.express as px

API_URL = "http://api:5000"

st.set_page_config(page_title="IDF Transport Dashboard", layout="wide")

def get_token():
    if "token" not in st.session_state:
        return None
    return st.session_state["token"]

def login_page():
    st.title("IDF Transport — Dashboard")
    st.subheader("Connexion")
    username = st.text_input("Utilisateur")
    password = st.text_input("Mot de passe", type="password")
    if st.button("Se connecter"):
        try:
            r = requests.post(API_URL + "/auth/login",
                json={"username": username, "password": password})
            if r.status_code == 200:
                st.session_state["token"] = r.json()["access_token"]
                st.rerun()
            else:
                st.error("Identifiants invalides")
        except Exception as e:
            st.error("Erreur connexion API : " + str(e))

def get_data(endpoint, params=None):
    token = get_token()
    headers = {"Authorization": "Bearer " + token}
    r = requests.get(API_URL + endpoint,
        headers=headers, params=params or {})
    if r.status_code == 200:
        return r.json()
    return None

def dashboard_page():
    st.title("IDF Transport — Analyse du reseau ferroviaire")

    token = get_token()
    headers = {"Authorization": "Bearer " + token}

    # KPIs
    summary = get_data("/api/v1/stats/summary")
    if summary:
        data = summary["data"]
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total validations", f"{int(data['total_validations']):,}")
        col2.metric("Nombre de gares",   str(data['nb_gares']))
        col3.metric("Nombre de lignes",  str(data['nb_lignes']))
        col4.metric("Predictions",       str(data['nb_predictions']))

    st.markdown("---")

    # Graphique 1 — Top 20 gares par frequentation
    st.subheader("Top 20 gares les plus frequentees")
    freq = get_data("/api/v1/frequentation", {"per_page": 100})
    if freq and freq["data"]:
        df1 = pd.DataFrame(freq["data"])
        df1_agg = df1.groupby("nom_gare")["total_validations_mois"].sum().reset_index()
        df1_agg = df1_agg.sort_values("total_validations_mois", ascending=False).head(20)
        fig1 = px.bar(df1_agg, x="nom_gare", y="total_validations_mois",
            title="Top 20 gares par validations",
            labels={"nom_gare": "Gare", "total_validations_mois": "Total validations"},
            color="total_validations_mois", color_continuous_scale="Blues")
        fig1.update_layout(xaxis_tickangle=-45)
        st.plotly_chart(fig1, use_container_width=True)

    st.markdown("---")

    
   # Graphique 2 — Evolution mensuelle par ligne
    st.subheader("Performance des lignes RER et Transilien")
    perf = get_data("/api/v1/performance-reseau", {"per_page": 100})
    if perf and perf["data"]:
        df2 = pd.DataFrame(perf["data"])
        df2["total_validations"] = pd.to_numeric(df2["total_validations"], errors="coerce").fillna(0)
        df2["mois_label"] = df2["annee"].astype(str) + "-" + df2["mois"].astype(str).str.zfill(2)
        df2_top = df2.groupby("ligne")["total_validations"].sum().nlargest(5).index.tolist()
        df2_filtered = df2[df2["ligne"].isin(df2_top)]
        df2_agg = df2_filtered.groupby(["mois_label", "ligne"])["total_validations"].sum().reset_index()
        df2_agg = df2_agg.sort_values("mois_label")
        fig2 = px.line(
            df2_agg,
            x="mois_label",
            y="total_validations",
            color="ligne",
            title="Evolution mensuelle des validations par ligne (Top 5)",
            labels={
                "mois_label": "Periode",
                "total_validations": "Total validations",
                "ligne": "Ligne"
            },
            markers=True
        )
        fig2.update_layout(xaxis_tickangle=-45)
        st.plotly_chart(fig2, use_container_width=True)

    st.markdown("---")

    # Graphique 3 — Heatmap pluie par ligne et mois
    st.subheader("Prediction du risque de retard selon la meteo")
    pred = get_data("/api/v1/prediction-retard", {"per_page": 100})
    if pred and pred["data"]:
        df3 = pd.DataFrame(pred["data"])
        df3["pluie_totale"] = pd.to_numeric(df3["pluie_totale"], errors="coerce").fillna(0)
        df3["mois_label"] = df3["mois"].astype(str).str.zfill(2)
        df3_pivot = df3.pivot_table(
            index="ligne",
            columns="mois_label",
            values="pluie_totale",
            aggfunc="mean"
        ).fillna(0)
        fig3 = px.imshow(
            df3_pivot,
            title="Heatmap : Pluie moyenne par ligne et par mois",
            labels={"x": "Mois", "y": "Ligne", "color": "Pluie (mm)"},
            color_continuous_scale="Blues",
            aspect="auto"
        )
        st.plotly_chart(fig3, use_container_width=True)
        st.caption("Plus la couleur est foncee, plus la pluie est importante et plus le risque de perturbation est eleve.")
    st.markdown("---")    
    # Tableau — Frequentation detaillee
    st.subheader("Detail frequentation par gare")
    if freq and freq["data"]:
        df_table = pd.DataFrame(freq["data"])
        cols = ["nom_gare", "ligne", "annee", "mois",
                "total_validations_mois", "pic_mensuel", "tendance"]
        cols_exist = [c for c in cols if c in df_table.columns]
        st.dataframe(df_table[cols_exist], use_container_width=True)

    if st.button("Se deconnecter"):
        del st.session_state["token"]
        st.rerun()

if get_token():
    dashboard_page()
else:
    login_page()