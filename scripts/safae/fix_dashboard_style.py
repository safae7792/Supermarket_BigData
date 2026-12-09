from pathlib import Path

path = Path("dashboard_test/app.py")
code = path.read_text(encoding="utf-8")

css = """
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
"""

assert "</style>" in code

code = code.replace("</style>", css + "\n</style>", 1)

path.write_text(code, encoding="utf-8")

print("AFFICHAGE DASHBOARD CORRIGE")
