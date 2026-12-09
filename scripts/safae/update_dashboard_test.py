from pathlib import Path

path = Path("dashboard_test/app.py")
code = path.read_text(encoding="utf-8")

# Ajout du bouton d'actualisation
old = 'ventes = read("ventes_dashboard").copy()'

new = '''if st.sidebar.button("Actualiser les donnees"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.caption("Environnement de test CDC")

ventes = read("ventes_dashboard").copy()'''

assert old in code
code = code.replace(old, new, 1)

# Correction du graphique mensuel
old = '    fig = px.line(\n        mensuel,'

new = '''    mensuel["annee"] = mensuel["mois"].str[:4]

    fig = px.line(
        mensuel,
        color="annee",'''

assert old in code
code = code.replace(old, new, 1)

# Correction du graphique journalier
old = '    indicateur = st.selectbox('

new = '''    daily["annee"] = daily["date_vente"].dt.year.astype(str)

    indicateur = st.selectbox('''

assert old in code
code = code.replace(old, new, 1)

old = '            daily,\n            x="date_vente",'

new = '''            daily,
            color="annee",
            x="date_vente",'''

assert old in code
code = code.replace(old, new, 1)

path.write_text(code, encoding="utf-8")

print("BOUTON ACTUALISATION AJOUTE")
print("GRAPHIQUE MENSUEL CORRIGE")
print("GRAPHIQUE JOURNALIER CORRIGE")
print("DASHBOARD TEST MIS A JOUR")
